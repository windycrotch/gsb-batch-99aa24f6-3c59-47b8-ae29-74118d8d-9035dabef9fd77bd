package pipeline_test

import (
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	tc "github.com/testcontainers/testcontainers-go/modules/compose"
	"github.com/testcontainers/testcontainers-go/wait"
	th "github.com/vnvo/prensio/test_helpers"
)

var testCtx *th.TestContext

func TestPipeline(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pipeline Suite")
}

var _ = BeforeSuite(func() {
	Expect(setupContext()).To(Succeed())
})

var _ = AfterSuite(func() {
	err := testCtx.Compose.Down()
	Expect(err.Error).Should(BeNil())
})

func setupContext() error {
	testCtx = th.NewTestContext()
	composePath := []string{testCtx.ComposePath}
	fmt.Println(testCtx)

	compose := tc.NewLocalDockerCompose(composePath, testCtx.TestUUID)
	waitService := fmt.Sprintf("kafka_3_%s", testCtx.TestUUID)

	err := compose.
		WithCommand([]string{"up", "-d"}).
		WithEnv(map[string]string{
			"uid":              testCtx.TestUUID,
			"TEST_DB_PORT":     strconv.Itoa(testCtx.MysqlPort),
			"TEST_ZK1_PORT":    strconv.Itoa(testCtx.ZK1Port),
			"TEST_ZK2_PORT":    strconv.Itoa(testCtx.ZK2Port),
			"TEST_KAFKA1_PORT": strconv.Itoa(testCtx.Kafka1Port),
			"TEST_KAFKA2_PORT": strconv.Itoa(testCtx.Kafka2Port),
			"TEST_KAFKA3_PORT": strconv.Itoa(testCtx.Kafka3Port),
		}).
		WaitForService(waitService, wait.ForLog("started (kafka.server.KafkaServer)")).
		Invoke()

	if err.Error != nil {
		compose.Down()
		return err.Error
	}

	// The Kafka log gate does not guarantee MySQL has finished its
	// entrypoint initialization (schema SQL + the switch from the temporary
	// init server to the real one). Wait for the published MySQL port to
	// accept TCP connections so the pipeline's canal connection does not
	// race the database startup (which previously caused EOF / 1236 flakiness).
	dbAddr := testCtx.GetDBAddr()
	Eventually(func() error {
		conn, dialErr := net.DialTimeout("tcp", dbAddr, 2*time.Second)
		if dialErr != nil {
			return dialErr
		}
		_ = conn.Close()
		return nil
	}, 90*time.Second, 500*time.Millisecond).Should(Succeed())

	testCtx.Compose = compose
	return nil
}

func cleanUpTestContext() error {
	err := testCtx.Compose.Down()
	if err.Error != nil {
		return err.Error
	}

	return nil
}
