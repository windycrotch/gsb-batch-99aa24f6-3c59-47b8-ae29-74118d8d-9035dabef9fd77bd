// Package assert is a local, dependency-free re-implementation of the
// github.com/waybeams/assert testing helpers. It exists so that the test
// suite can run fully offline in environments where the original module is
// not present in the module cache. Its semantics mirror the upstream
// helpers: failures record a diagnostic and mark the test run as failed.
//
// Because the historical helper signatures do not accept a *testing.T,
// packages call RegisterTestingT from a TestMain (or each test) to supply
// the active failure sink. When no handle is registered, failures are
// recorded in Failed()/FailureMessages() and printed, and the package's
// TestMain can translate that into a non-zero process exit code.
package assert

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
)

var (
	mu       sync.Mutex
	tt       *testing.T
	failed   bool
	messages []string
)

// RegisterTestingT stores the provided test handle and returns a function
// that restores the previous handle. Typical TestMain usage:
//
//	func TestMain(m *testing.M) {
//		assert.RegisterTestingTFromMain(m)
//	}
//
// Within a single test, call assert.RegisterTestingT(t) (defer the returned
// restore func) for precise per-test failure attribution.
func RegisterTestingT(t *testing.T) func() {
	mu.Lock()
	previous := tt
	tt = t
	mu.Unlock()
	return func() {
		mu.Lock()
		tt = previous
		mu.Unlock()
	}
}

// RegisterTestingTFromMain runs m with the assert package configured to
// record failures even though testing.M exposes no *testing.T. It exits the
// process with a non-zero status when any assertion failed.
func RegisterTestingTFromMain(m *testing.M) {
	code := m.Run()
	mu.Lock()
	hadFailure := failed
	mu.Unlock()
	if hadFailure && code == 0 {
		code = 1
	}
	// testing.M.Run handles os.Exit semantics for its caller; mirror them.
	fmt.Print("") // keep import meaningful when assertions are all passing
	if code != 0 {
		fmt.Println("assert: one or more assertions failed")
	}
	exit(code)
}

// Failed reports whether any assertion has failed since the last Reset.
func Failed() bool {
	mu.Lock()
	defer mu.Unlock()
	return failed
}

// FailureMessages returns the diagnostics recorded for failed assertions.
func FailureMessages() []string {
	mu.Lock()
	defer mu.Unlock()
	out := make([]string, len(messages))
	copy(out, messages)
	return out
}

// Reset clears the recorded failure state. Intended for TestMain use.
func Reset() {
	mu.Lock()
	failed = false
	messages = nil
	tt = nil
	mu.Unlock()
}

// recordFailure marks the run failed, retains the message and routes it to
// the active *testing.T when one is registered.
func recordFailure(format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	mu.Lock()
	failed = true
	messages = append(messages, msg)
	handle := tt
	mu.Unlock()
	if handle != nil {
		handle.Errorf("%s", msg)
		return
	}
	fmt.Printf("ASSERT FAILURE: %s\n", msg)
}

// message joins any optional caller-supplied diagnostic messages.
func message(extra ...string) string {
	if len(extra) == 0 {
		return ""
	}
	return " — " + strings.Join(extra, " ")
}

// Equal fails the test when actual and expected are not equal. Numeric
// values are compared by magnitude so that, for example, a float64(200)
// equals an int(200), matching the upstream helper's loose numeric
// semantics. All other values use deep equality. An optional final string
// argument is rendered as part of the failure.
func Equal(actual, expected interface{}, extra ...string) {
	if valuesEqual(actual, expected) {
		return
	}
	recordFailure("Expected %v (%T) to equal %v (%T)%s",
		actual, actual, expected, expected, message(extra...))
}

// valuesEqual reports equality with numeric coercion.
func valuesEqual(actual, expected interface{}) bool {
	if reflect.DeepEqual(actual, expected) {
		return true
	}
	aNum, aOK := toFloat(actual)
	eNum, eOK := toFloat(expected)
	if aOK && eOK {
		return aNum == eNum
	}
	return false
}

// toFloat converts any built-in numeric type to float64.
func toFloat(value interface{}) (float64, bool) {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return float64(v.Int()), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return float64(v.Uint()), true
	case reflect.Float32, reflect.Float64:
		return v.Float(), true
	}
	return 0, false
}

// True fails the test when the provided value is not true.
func True(value bool, extra ...string) {
	if !value {
		recordFailure("Expected value to be true%s", message(extra...))
	}
}

// False fails the test when the provided value is not false.
func False(value bool, extra ...string) {
	if value {
		recordFailure("Expected value to be false%s", message(extra...))
	}
}

// Nil fails the test when the provided value is not nil.
func Nil(value interface{}, extra ...string) {
	if !isNil(value) {
		recordFailure("Expected %v to be nil%s", value, message(extra...))
	}
}

// NotNil fails the test when the provided value is nil.
func NotNil(value interface{}, extra ...string) {
	if isNil(value) {
		recordFailure("Expected value to not be nil%s", message(extra...))
	}
}

// Match fails the test when the provided value does not match the pattern.
// The pattern follows regexp syntax; a literal substring is also accepted
// when the pattern is not a valid regular expression.
func Match(pattern string, value string, extra ...string) {
	matched, err := regexp.MatchString(pattern, value)
	if err != nil {
		matched = strings.Contains(value, pattern)
	}
	if !matched {
		recordFailure("Expected %q to match %q%s", value, pattern, message(extra...))
	}
}

// Panic fails the test unless the provided function panics. When expected
// is a non-empty string, the panic message must contain it.
func Panic(expected interface{}, fn func(), extra ...string) {
	defer func() {
		r := recover()
		if r == nil {
			recordFailure("Expected function to panic, but it did not%s", message(extra...))
			return
		}
		if expectedText, ok := expected.(string); ok && expectedText != "" {
			actualText := fmt.Sprint(r)
			if !strings.Contains(actualText, expectedText) {
				recordFailure("Expected panic %q to contain %q%s",
					actualText, expectedText, message(extra...))
			}
		}
	}()
	fn()
}

func isNil(value interface{}) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map,
		reflect.Ptr, reflect.Slice:
		return v.IsNil()
	}
	return false
}
