package tenant

import "encoding/json"

// StringMap is a map[string]string that gracefully handles empty JSON arrays ([])
// sent instead of JSON objects ({}).
type StringMap map[string]string

func (m *StringMap) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		*m = nil
		return nil
	}
	// Treat any array as an empty map.
	if len(data) > 0 && data[0] == '[' {
		*m = StringMap{}
		return nil
	}
	var result map[string]string
	if err := json.Unmarshal(data, &result); err != nil {
		return err
	}
	*m = StringMap(result)
	return nil
}

// StringList accepts a single string or an array of strings.
type StringList []string

func (l *StringList) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		*l = StringList{s}
		return nil
	}
	var list []string
	if err := json.Unmarshal(data, &list); err != nil {
		return err
	}
	*l = StringList(list)
	return nil
}

// Function represents a pipeline function definition from the compiled tenant config.
type Function struct {
	Name              string         `json:"name"`
	BypassSchemaFlags bool           `json:"bypass_schema_flags"`
	Route             FunctionRoute  `json:"route"`
	Steps             []FunctionStep `json:"steps"`
}

// NeedsAuth reports whether the route requires a signed-in user.
func (r FunctionRoute) NeedsAuth() bool { return r.AuthRequired || len(r.Roles) > 0 }

// FunctionRoute defines the HTTP route for a pipeline function.
type FunctionRoute struct {
	Path         string `json:"path"`
	Method       string `json:"method"`
	AuthRequired bool   `json:"auth_required"`
	// Roles limits the function to users with one of these roles (implies
	// auth_required).
	Roles     []string  `json:"roles,omitempty"`
	URLParams StringMap `json:"url_params,omitempty"`
	// Input declares the accepted request fields: the JSON body, or the query
	// string for GET. Requests that don't match get a 400 before any step runs.
	Input map[string]InputField `json:"input,omitempty"`
}

// InputField is one declared request field. Min and Max bound a string's
// length, a number's value or an array's length.
type InputField struct {
	Type     string   `json:"type"` // string | number | integer | boolean | object | array | any
	Required bool     `json:"required,omitempty"`
	Min      *float64 `json:"min,omitempty"`
	Max      *float64 `json:"max,omitempty"`
	Pattern  string   `json:"pattern,omitempty"`
	Enum     []any    `json:"enum,omitempty"`
	Format   string   `json:"format,omitempty"` // email | uuid | date | datetime | url
	Default  any      `json:"default,omitempty"`
}

// StepInclude attaches related rows to each row of a db.select result.
type StepInclude struct {
	Table   string   `json:"table"`
	Columns []string `json:"columns,omitempty"`
}

// FunctionStep represents a single step in a pipeline function.
type FunctionStep struct {
	Type       string         `json:"type"`
	Table      string         `json:"table,omitempty"`
	Columns    []string       `json:"columns,omitempty"`
	Where      map[string]any `json:"where,omitempty"`
	Data       map[string]any `json:"data,omitempty"`
	Assign     string         `json:"assign,omitempty"`
	Mode       string         `json:"mode,omitempty"`
	To         []string       `json:"to,omitempty"`
	CC         []string       `json:"cc,omitempty"`
	BCC        []string       `json:"bcc,omitempty"`
	Subject    string         `json:"subject,omitempty"`
	TemplateID string         `json:"template_id,omitempty"`
	HTML       string         `json:"html,omitempty"`
	Text       string         `json:"text,omitempty"`
	ReplyTo    string         `json:"reply_to,omitempty"`

	// db.select / db.aggregate
	OrderBy    StringList    `json:"order_by,omitempty"` // "column" or "column desc"
	Limit      any           `json:"limit,omitempty"`    // number or template
	Offset     any           `json:"offset,omitempty"`   // number or template
	Single     bool          `json:"single,omitempty"`   // assign the first row (or null) instead of an array
	Include    []StepInclude `json:"include,omitempty"`
	GroupBy    []string      `json:"group_by,omitempty"`
	Aggregates StringMap     `json:"aggregates,omitempty"` // alias -> "count" | "sum:column" | ...

	// Logic: if
	Condition string         `json:"condition,omitempty"`
	Then      []FunctionStep `json:"then,omitempty"`
	Else      []FunctionStep `json:"else,omitempty"`

	// Logic: foreach, transaction, try
	Items    string         `json:"items,omitempty"`
	As       string         `json:"as,omitempty"`
	SubSteps []FunctionStep `json:"steps,omitempty"`
	Catch    []FunctionStep `json:"catch,omitempty"`

	// fail
	Message string `json:"message,omitempty"`

	// Transform
	Input      string    `json:"input,omitempty"`
	Field      string    `json:"field,omitempty"`
	Fields     StringMap `json:"fields,omitempty"`
	Expression string    `json:"expression,omitempty"` // transform.math: arithmetic expression
	Operation  string    `json:"operation,omitempty"`  // transform.datetime: "add" | "subtract"
	Unit       string    `json:"unit,omitempty"`       // transform.datetime: "seconds" | "minutes" | "hours" | "days"

	// set_variable
	Value any `json:"value,omitempty"`

	// Response
	StatusCode int `json:"status_code,omitempty"`

	// function.call
	FunctionID string         `json:"function_id,omitempty"`
	Args       map[string]any `json:"args,omitempty"`
	// job.enqueue: seconds to wait (number or template) and how often to
	// try before the job fails.
	Delay       any `json:"delay,omitempty"`
	MaxAttempts int `json:"max_attempts,omitempty"`

	// http.request
	URL         string    `json:"url,omitempty"`
	HTTPMethod  string    `json:"method,omitempty"` // GET | POST | PUT | PATCH | DELETE
	Headers     StringMap `json:"headers,omitempty"`
	QueryParams StringMap `json:"query,omitempty"`
	Body        StringMap `json:"body,omitempty"`
	BodyRaw     string    `json:"body_raw,omitempty"` // raw templated request body (nested JSON ok); takes precedence over Body
	// Timeout bounds one HTTP attempt in whole seconds (0 = the default:
	// 10s for a plain step, 2s inside a settlement). Retries is how many
	// additional attempts a transient failure (timeout, connection error,
	// 5xx, 429) gets; at most 3. RetryDelay is the base backoff in seconds
	// (default 0.25s; it doubles between attempts).
	Timeout    any `json:"timeout,omitempty"`
	Retries    any `json:"retries,omitempty"`
	RetryDelay any `json:"retry_delay,omitempty"`
	// IdempotencyKey is sent as the Idempotency-Key header so a provider
	// applies one logical call once however often the step retries it. A
	// non-GET without a key is never retried (a timeout retry could submit
	// the charge twice); inside a settlement the key is minted, recorded and
	// reused automatically.
	IdempotencyKey string `json:"idempotency_key,omitempty"`

	// settlement: an idempotent, single-flight, recoverable block keyed by
	// Key (typically {{request.order_id}}). At most one attempt advances the
	// key at a time; concurrent callers wait and replay the winner's result or
	// take over after a failure/expired lease.
	Key string `json:"key,omitempty"`
	// Lease (whole seconds, default 30) bounds one attempt and lets a later
	// request take over when its owner stopped without releasing the key.
	// Wait (default 5) is how long a concurrent request polls for the owner
	// before answering "settlement in progress" (HTTP 503). Deadline (0 =
	// none) bounds the whole attempt body in seconds.
	Lease    any `json:"lease,omitempty"`
	Wait     any `json:"wait,omitempty"`
	Deadline any `json:"deadline,omitempty"`
	// The attempt body is the existing "steps" list (SubSteps): external
	// calls and reads only. It must not write tables, send email or write an
	// HTTP response, because a failure here leaves the database untouched.
	// Commit steps apply every database write (stock deduction, order status,
	// settlement record) in ONE transaction together with the stored result,
	// so order/stock and the replayable outcome commit atomically.
	Commit []FunctionStep `json:"commit,omitempty"`
	// After steps run once the commit succeeded (e.g. receipts/webhooks);
	// their failure is swallowed because the settlement is already durable.
	After []FunctionStep `json:"after,omitempty"`
	// Result is the response body every caller replays on success; templates
	// resolve against the attempt's variables (e.g. {{charge.id}}).
	Result map[string]any `json:"result,omitempty"`
}
