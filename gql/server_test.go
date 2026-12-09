package gql

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"testing"
	"time"

	"github.com/dgrijalva/jwt-go"
	"github.com/stretchr/testify/assert"
	"github.com/tengen-io/server/repository"
	"github.com/tengen-io/server/test"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"strings"
)

func TestServer_LoginHandler(t *testing.T) {
	if test.DB() == nil {
		t.Skip("skipping Postgres-backed test: TENGEN_DB_HOST not configured")
	}
	server := makeTestServer()
	reqBody := "{\"email\": \"test1@tengen.io\", \"password\": \"hunter2\"}"

	req, err := http.NewRequest("POST", "/login", strings.NewReader(reqBody))
	assert.NoError(t, err)

	rr := httptest.NewRecorder()
	handler := server.LoginHandler()
	handler.ServeHTTP(rr, req)

	assert.Equal(t, rr.Code, 200)

	var resp struct{ Token string }

	bodyBuf, _ := ioutil.ReadAll(rr.Body)
	json.Unmarshal(bodyBuf, &resp)

	_, err = jwt.Parse(resp.Token, func(token *jwt.Token) (interface{}, error) {
		return []byte("supersecret"), nil
	})

	assert.NoError(t, err)
}

func TestServer_RegistrationHandler(t *testing.T) {
	if test.DB() == nil {
		t.Skip("skipping Postgres-backed test: TENGEN_DB_HOST not configured")
	}
	server := makeTestServer()

	testCases := []struct {
		testname         string
		email            string
		password         string
		username         string
		expectedResponse int
	}{
		{"add user", "test2@tengen.io", "test2", "test 2 user", 200},
		{"add empty user", "", "", "", 400},
	}

	for _, testCase := range testCases {
		t.Run(testCase.testname, func(t *testing.T) {
			reqBody := fmt.Sprintf("{\"email\":\"%s\",\"password\":\"%s\",\"name\":\"%s\"}", testCase.email, testCase.password, testCase.username)
			req, err := http.NewRequest("POST", "/register", strings.NewReader(reqBody))
			assert.NoError(t, err)
			rr := httptest.NewRecorder()
			handler := server.RegistrationHandler()
			handler.ServeHTTP(rr, req)
			assert.Equal(t, testCase.expectedResponse, rr.Code)
		})
	}
}

func makeTestServer() *server {
	config := serverConfig{
		Host: "", Port: 0, GraphiQLEnabled: false,
	}
	repo := repository.NewRepository(test.DB(), test.PubSub())
	auth := auth{
		signingKey:  []byte("supersecret"),
		jwtLifetime: 24 * time.Hour,
		repo:        *repo,
		bcryptCost:  4,
	}
	return newServer(&config, nil, auth, repo)
}

func TestMain(m *testing.M) {
	// The historical suite needs a live Postgres. Skip that harness when no
	// DB is configured so the non-DB tests still compile and run.
	if os.Getenv("TENGEN_DB_HOST") == "" {
		log.Println("TENGEN_DB_HOST not set; skipping Postgres test harness")
		os.Exit(m.Run())
	}
	test.TestMain(m, "gql")
}
