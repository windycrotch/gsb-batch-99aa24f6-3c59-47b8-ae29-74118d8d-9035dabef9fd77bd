package main

import (
	"net/http"
	"net/url"
	"strings"
)

// robotsRules holds the Allow and Disallow path prefixes that apply to
// webmri. A nil *robotsRules allows everything (no robots.txt, or an
// unreadable one).
type robotsRules struct {
	allow    []string
	disallow []string
}

// robotsToken is the product token webmri answers to in robots.txt
// User-agent lines, taken from the start of the User-Agent header.
func robotsToken(ua string) string {
	ua = strings.ToLower(strings.TrimSpace(ua))
	if i := strings.IndexAny(ua, "/ "); i >= 0 {
		ua = ua[:i]
	}
	return ua
}

// fetchRobots downloads robots.txt for base's origin. It returns nil unless
// the file was served with a 2xx status.
func fetchRobots(client *http.Client, base *url.URL, opt Options) []byte {
	root := &url.URL{Scheme: base.Scheme, Host: base.Host}
	resp, data, _, err := get(client, root.String()+"/robots.txt", opt.UserAgent)
	if err != nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil
	}
	return data
}

// parseRobots reads the rules that apply to the user agent ua from a
// robots.txt body. Groups naming webmri's token win over the "*" group; when
// neither exists nothing is disallowed. Only path prefixes are matched:
// wildcards inside a rule are not interpreted.
func parseRobots(data []byte, ua string) *robotsRules {
	token := robotsToken(ua)
	var own, star robotsRules
	var haveOwn, haveStar bool
	var agents []string
	inRules := false
	for _, line := range strings.Split(string(data), "\n") {
		if i := strings.Index(line, "#"); i >= 0 {
			line = line[:i]
		}
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.ToLower(strings.TrimSpace(key))
		val = strings.TrimSpace(val)
		switch key {
		case "user-agent":
			if inRules {
				agents, inRules = nil, false
			}
			agents = append(agents, strings.ToLower(val))
		case "allow", "disallow":
			inRules = true
			for _, a := range agents {
				var target *robotsRules
				switch {
				case a == "*":
					target, haveStar = &star, true
				case token != "" && a == token:
					target, haveOwn = &own, true
				default:
					continue
				}
				if val == "" {
					continue // "Disallow:" with no value allows everything
				}
				if key == "allow" {
					target.allow = append(target.allow, val)
				} else {
					target.disallow = append(target.disallow, val)
				}
			}
		}
	}
	switch {
	case haveOwn:
		return &own
	case haveStar:
		return &star
	}
	return nil
}

// allowed reports whether rules permit fetching raw. The longest matching
// prefix wins, and Allow beats Disallow when they are the same length.
func (r *robotsRules) allowed(raw string) bool {
	if r == nil {
		return true
	}
	u, err := url.Parse(raw)
	if err != nil {
		return true
	}
	p := u.EscapedPath()
	if p == "" {
		p = "/"
	}
	if u.RawQuery != "" {
		p += "?" + u.RawQuery
	}
	longest := func(prefixes []string) int {
		best := -1
		for _, pre := range prefixes {
			if strings.HasPrefix(p, pre) && len(pre) > best {
				best = len(pre)
			}
		}
		return best
	}
	d := longest(r.disallow)
	return d < 0 || longest(r.allow) >= d
}
