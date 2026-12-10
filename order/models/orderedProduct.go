package models

type ProductsInfo struct {
	ID        uint `gorm:"primaryKey;autoIncrement"`
	OrderID   uint `gorm:"index:idx_order_products_order_id"`
	ProductID string
	Quantity  int
}

func (ProductsInfo) TableName() string {
	return "order_products"
}
