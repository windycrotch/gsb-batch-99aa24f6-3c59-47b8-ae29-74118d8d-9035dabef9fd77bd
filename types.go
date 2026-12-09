package main

// Evidence records where a claim came from: the URL it was seen on and what
// exactly was seen there. Every claim in a report carries evidence.
type Evidence struct {
	URL    string `json:"url"`
	Detail string `json:"detail"`
}

// Finding is one detected fact about the target, labelled observed (directly
// seen in a response) or inferred (suggested by a pattern, not confirmed).
type Finding struct {
	Name       string     `json:"name"`
	Category   string     `json:"category"`
	Confidence string     `json:"confidence"`
	Evidence   []Evidence `json:"evidence"`
}

// FormInfo describes one HTML form found on a page.
type FormInfo struct {
	Page   string   `json:"page"`
	Action string   `json:"action"`
	Method string   `json:"method"`
	Inputs []string `json:"inputs"`
}

// FeedInfo describes a feed link found on a page.
type FeedInfo struct {
	URL  string `json:"url"`
	Page string `json:"page"`
	// Via names a non-HTML evidence source, such as "Link header".
	Via string `json:"via,omitempty"`
}

// RedirectHop is one redirect followed while fetching a page: the URL that
// answered, its status code and the Location it pointed to.
type RedirectHop struct {
	URL      string `json:"url"`
	Status   int    `json:"status"`
	Location string `json:"location"`
}

// PageResult is the fetch outcome for one page.
type PageResult struct {
	URL              string `json:"url"`
	Status           int    `json:"status"`
	Bytes            int    `json:"bytes"`
	DurationMS       int64  `json:"duration_ms"`
	Title            string `json:"title,omitempty"`
	Description      string `json:"description,omitempty"`
	Images           int    `json:"images"`
	ImagesMissingAlt int    `json:"images_missing_alt"`
	ImagesEmptyAlt   int    `json:"images_empty_alt"`
	HasLang          bool   `json:"has_lang"`
	HasH1            bool   `json:"has_h1"`
	Scripts          int    `json:"scripts"`
	Stylesheets      int    `json:"stylesheets"`
	// SoftNotFound is an inferred note, set when a 2xx HTML page's title reads
	// like an error page (a possible soft 404). It is a hint, never a claim.
	SoftNotFound string `json:"soft_404,omitempty"`
	// Redirects lists the hops followed from the requested URL to URL, in
	// order. It is empty when the page answered without redirecting.
	Redirects []RedirectHop `json:"redirects,omitempty"`
	Error     string        `json:"error,omitempty"`
}

// TokenCount is one design token and how often it appeared.
type TokenCount struct {
	Token string `json:"token"`
	Count int    `json:"count"`
}

// MetaToken is one design-relevant <meta> value (theme-color or a basic Open
// Graph property) and the page it was first seen on.
type MetaToken struct {
	Property string `json:"property"`
	Value    string `json:"value"`
	Page     string `json:"page"`
}

// DesignTokens is the extracted design-system surface of the target.
type DesignTokens struct {
	CustomProperties map[string]string `json:"custom_properties,omitempty"`
	TopColors        []TokenCount      `json:"top_colors,omitempty"`
	TopFonts         []TokenCount      `json:"top_fonts,omitempty"`
	Meta             []MetaToken       `json:"meta,omitempty"`
	Stylesheets      int               `json:"stylesheets_scanned"`
}

// APIHit is one URL that looks like a programmatic surface.
type APIHit struct {
	URL    string `json:"url"`
	Kind   string `json:"kind"` // api | graphql | docs
	Source string `json:"source"`
	// Via names a non-HTML evidence source, such as "Link header".
	Via string `json:"via,omitempty"`
}

// Report is the full anatomy of the target.
type Report struct {
	Tool      string       `json:"tool"`
	Version   string       `json:"version"`
	Target    string       `json:"target"`
	ScannedAt string       `json:"scanned_at"`
	WallMS    int64        `json:"wall_ms"`
	Pages     []PageResult `json:"pages"`
	Stack     []Finding    `json:"stack"`
	Design    DesignTokens `json:"design"`
	Routes    []string     `json:"routes"`
	Forms     []FormInfo   `json:"forms"`
	Feeds     []FeedInfo   `json:"feeds"`
	APIs      []APIHit     `json:"api_surface"`
	Notes     []string     `json:"notes"`
}
