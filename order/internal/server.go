package internal

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"

	mapset "github.com/deckarep/golang-set/v2"
	account "github.com/rasadov/EcommerceAPI/account/client"
	"github.com/rasadov/EcommerceAPI/order/models"
	"github.com/rasadov/EcommerceAPI/order/proto/pb"
	product "github.com/rasadov/EcommerceAPI/product/client"
	productmodels "github.com/rasadov/EcommerceAPI/product/models"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type grpcServer struct {
	pb.UnimplementedOrderServiceServer
	service       Service
	accountClient *account.Client
	productClient *product.Client
}

func ListenGRPC(service Service, accountURL string, productURL string, port int) error {
	accountClient, err := account.NewClient(accountURL)
	if err != nil {
		return err
	}

	productClient, err := product.NewClient(productURL)
	if err != nil {
		accountClient.Close()
		return err
	}

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		accountClient.Close()
		productClient.Close()
		return err
	}

	serv := grpc.NewServer()
	pb.RegisterOrderServiceServer(serv, &grpcServer{
		pb.UnimplementedOrderServiceServer{},
		service,
		accountClient,
		productClient,
	})
	reflection.Register(serv)

	return serv.Serve(lis)
}

func (server *grpcServer) PostOrder(ctx context.Context, request *pb.PostOrderRequest) (*pb.PostOrderResponse, error) {
	if len(request.Products) == 0 {
		return nil, status.Errorf(codes.InvalidArgument, "%s: empty cart", ErrInvalidOrder)
	}

	// Validate every line up-front: duplicate product ids or non-positive
	// quantities are rejected rather than silently aggregated/dropped.
	requestedIDs := mapset.NewSet[string]()
	for _, p := range request.Products {
		if p == nil || p.Id == "" || p.Quantity == 0 {
			return nil, status.Errorf(codes.InvalidArgument,
				"%s: product id and positive quantity are required", ErrInvalidOrder)
		}
		if requestedIDs.Contains(p.Id) {
			return nil, status.Errorf(codes.InvalidArgument,
				"%s: duplicated product line %q", ErrInvalidOrder, p.Id)
		}
		requestedIDs.Add(p.Id)
	}

	if _, err := server.accountClient.GetAccount(ctx, request.AccountId); err != nil {
		log.Println("Error getting account", err)
		return nil, status.Errorf(codes.Unavailable, "%s: %v", ErrAccountValidationFailed, err)
	}

	productIDs := requestedIDs.ToSlice()
	orderedProducts, err := server.productClient.GetProducts(ctx, 0, 0, productIDs, "")
	if err != nil {
		log.Println("Error getting ordered products", err)
		return nil, status.Errorf(codes.Unavailable, "%s: %v", ErrProductServiceUnavailable, err)
	}

	// Reject the whole order if the product service cannot confirm every
	// requested product. We never price and persist the surviving subset.
	returnedIDs := mapset.NewSet[string]()
	for _, p := range orderedProducts {
		returnedIDs.Add(p.ID)
	}
	if returnedIDs.Cardinality() != requestedIDs.Cardinality() || !returnedIDs.IsSuperset(requestedIDs) {
		missing := requestedIDs.Difference(returnedIDs).ToSlice()
		log.Printf("order rejected: product service returned %d of %d products, missing=%v",
			returnedIDs.Cardinality(), requestedIDs.Cardinality(), missing)
		return nil, status.Errorf(codes.FailedPrecondition,
			"%s: missing products %v", ErrProductValidationFailed, missing)
	}

	// Build one priced line per request line.
	productsByID := make(map[string]productmodels.Product, len(orderedProducts))
	for _, p := range orderedProducts {
		productsByID[p.ID] = p
	}

	var products []*models.OrderedProduct
	totalPrice := 0.0
	for _, requestProduct := range request.Products {
		p := productsByID[requestProduct.Id]
		productObj := &models.OrderedProduct{
			ID:          p.ID,
			Name:        p.Name,
			Description: p.Description,
			Price:       p.Price,
			Quantity:    requestProduct.Quantity,
		}
		products = append(products, productObj)
		totalPrice += productObj.Price * float64(productObj.Quantity)
	}

	postOrder, err := server.service.PostOrder(ctx, request.AccountId, totalPrice, products)
	if err != nil {
		log.Println("Error posting order", err)
		return nil, mapOrderError(err)
	}

	orderProto := &pb.Order{
		Id:            uint64(postOrder.ID),
		AccountId:     postOrder.AccountID,
		TotalPrice:    postOrder.TotalPrice,
		PaymentStatus: postOrder.PaymentStatus,
		Products:      []*pb.ProductInfo{},
	}
	orderProto.CreatedAt, _ = postOrder.CreatedAt.MarshalBinary()
	for _, p := range postOrder.Products {
		orderProto.Products = append(orderProto.Products, &pb.ProductInfo{
			Id:          p.ID,
			Name:        p.Name,
			Description: p.Description,
			Price:       p.Price,
			Quantity:    p.Quantity,
		})
	}

	return &pb.PostOrderResponse{
		Order: orderProto,
	}, nil
}

func (server *grpcServer) GetOrdersForAccount(ctx context.Context, request *wrapperspb.UInt64Value) (*pb.GetOrdersForAccountResponse, error) {
	accountOrders, err := server.service.GetOrdersForAccount(ctx, request.Value)
	if err != nil {
		log.Println(err)
		return nil, mapOrderError(err)
	}

	// Taking unique products. We use set to avoid repeating
	productIDsSet := mapset.NewSet[string]()
	for _, o := range accountOrders {
		for _, p := range o.Products {
			productIDsSet.Add(p.ID)
		}
	}

	productIDs := productIDsSet.ToSlice()

	var products []productmodels.Product
	// Only call the product service when there is something to decorate; an
	// empty slice would otherwise be an unnecessary remote round trip on the
	// latency-sensitive query path.
	if len(productIDs) > 0 {
		products, err = server.productClient.GetProducts(ctx, 0, 0, productIDs, "")
		if err != nil {
			log.Println("Error getting account products: ", err)
			return nil, status.Errorf(codes.Unavailable, "%s: %v", ErrProductServiceUnavailable, err)
		}
	}

	// Collecting orders

	var orders []*pb.Order
	for _, order := range accountOrders {
		// Encode order
		encodedOrder := &pb.Order{
			AccountId:     order.AccountID,
			Id:            uint64(order.ID),
			TotalPrice:    order.TotalPrice,
			PaymentStatus: order.PaymentStatus,
			Products:      []*pb.ProductInfo{},
		}
		encodedOrder.CreatedAt, _ = order.CreatedAt.MarshalBinary()

		// Decorate orders with products
		for _, orderedProduct := range order.Products {
			// Populate product fields
			for _, prod := range products {
				if prod.ID == orderedProduct.ID {
					orderedProduct.Name = prod.Name
					orderedProduct.Description = prod.Description
					orderedProduct.Price = prod.Price
					break
				}
			}

			encodedOrder.Products = append(encodedOrder.Products, &pb.ProductInfo{
				Id:          orderedProduct.ID,
				Name:        orderedProduct.Name,
				Description: orderedProduct.Description,
				Price:       orderedProduct.Price,
				Quantity:    orderedProduct.Quantity,
			})
		}

		orders = append(orders, encodedOrder)
	}
	return &pb.GetOrdersForAccountResponse{Orders: orders}, nil
}

func (server *grpcServer) UpdateOrderStatus(ctx context.Context, request *pb.UpdateOrderStatusRequest) (*emptypb.Empty, error) {
	alreadyApplied, err := server.service.UpdateOrderPaymentStatus(ctx, request.OrderId, request.Status)
	if err != nil {
		log.Println("Error updating order status", err)
		return nil, mapOrderError(err)
	}

	// Both first-time application and duplicate convergence return success;
	// the difference is logged/observable but never produces another event.
	log.Printf("order %d payment status=%s processed (duplicate=%v)",
		request.OrderId, request.Status, alreadyApplied)
	return &emptypb.Empty{}, nil
}

// mapOrderError translates internal, classifiable errors into gRPC status
// codes so every failure path is distinguishable by clients instead of being
// reported as a generic internal error.
func mapOrderError(err error) error {
	switch {
	case errors.Is(err, ErrInvalidOrder):
		return status.Errorf(codes.InvalidArgument, "%v", err)
	case errors.Is(err, ErrInvalidPaymentStatus):
		return status.Errorf(codes.InvalidArgument, "%v", err)
	case errors.Is(err, ErrProductValidationFailed):
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	case errors.Is(err, ErrOrderNotFound):
		return status.Errorf(codes.NotFound, "%v", err)
	case errors.Is(err, ErrPaymentStatusConflict):
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	case errors.Is(err, ErrProductServiceUnavailable),
		errors.Is(err, ErrAccountValidationFailed),
		errors.Is(err, ErrOutboxUnavailable):
		return status.Errorf(codes.Unavailable, "%v", err)
	case errors.Is(err, ErrEventAlreadyEnqueued):
		// Idempotent re-enqueue is effectively success.
		return status.Errorf(codes.OK, "%v", err)
	default:
		return status.Errorf(codes.Internal, "internal order service error: %v", err)
	}
}
