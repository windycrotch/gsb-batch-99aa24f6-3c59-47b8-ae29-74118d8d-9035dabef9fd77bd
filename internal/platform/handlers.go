package platform

import (
	"encoding/csv"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"vulnotp/internal/labs"
)

func urlEscape(s string) string { return url.QueryEscape(s) }

// flagLevels are the levels that award a flag (impossible does not).
var flagLevels = []string{labs.Low, labs.Medium, labs.High}

type dashLab struct {
	ID      string
	Title   string
	Summary string
	Level   string
	Solved  map[string]bool
}

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	pid := s.PlayerID(r)
	p, _ := s.store.PlayerByID(pid)
	var list []dashLab
	for _, l := range labs.All() {
		solved := map[string]bool{}
		for _, lv := range flagLevels {
			if s.store.HasSolve(pid, l.ID, lv) {
				solved[lv] = true
			}
		}
		list = append(list, dashLab{
			ID: l.ID, Title: l.Title, Summary: l.Summary,
			Level: s.Level(pid, l.ID), Solved: solved,
		})
	}
	s.rn.render(w, "dashboard", view{
		Title: "Labs", Player: p, Flash: s.flash(r),
		D: map[string]any{"labs": list},
	})
}

func (s *Server) submitFlag(w http.ResponseWriter, r *http.Request) {
	pid := s.PlayerID(r)
	// Stamp the request with the ledger generation it was issued under; if
	// an admin reset lands before the write commits, it is rejected instead
	// of resurrecting a pre-reset score.
	epoch := s.store.LedgerEpoch()
	sub := strings.TrimSpace(r.FormValue("flag"))
	for _, l := range labs.All() {
		for _, lv := range flagLevels {
			if makeFlag(s.store.secret, pid, l.ID, lv) == sub {
				inserted, err := s.store.RecordSolve(pid, l.ID, lv, labs.Points(lv), epoch)
				switch {
				case errors.Is(err, ErrStaleEpoch):
					s.redirErr(w, r, "/dashboard", "Scoreboard was reset — submission not counted, please resubmit")
				case err != nil:
					s.redirErr(w, r, "/dashboard", "Could not record solve — please retry")
				case !inserted:
					s.redirErr(w, r, "/dashboard", "Already solved: "+l.ID+" "+lv)
				default:
					s.redirErr(w, r, "/dashboard", "Correct! +"+strconv.Itoa(labs.Points(lv))+" ("+l.ID+" "+lv+")")
				}
				return
			}
		}
	}
	s.redirErr(w, r, "/dashboard", "Invalid flag")
}

func (s *Server) scoreboard(w http.ResponseWriter, r *http.Request) {
	p, _ := s.store.PlayerByID(s.PlayerID(r))
	rows, _ := s.store.Scoreboard()
	s.rn.render(w, "scoreboard", view{Title: "Scoreboard", Player: p, D: map[string]any{"rows": rows}})
}

func (s *Server) inbox(w http.ResponseWriter, r *http.Request) {
	pid := s.PlayerID(r)
	p, _ := s.store.PlayerByID(pid)
	msgs, _ := s.store.Messages(pid)
	s.rn.render(w, "inbox", view{Title: "Inbox", Player: p, D: map[string]any{"msgs": msgs}})
}

func (s *Server) inboxClear(w http.ResponseWriter, r *http.Request) {
	s.store.ClearMessages(s.PlayerID(r))
	http.Redirect(w, r, "/inbox", http.StatusSeeOther)
}

type hintItem struct {
	Idx      int
	Num      int
	Text     string
	Unlocked bool
}

func (s *Server) source(w http.ResponseWriter, r *http.Request) {
	pid := s.PlayerID(r)
	p, _ := s.store.PlayerByID(pid)
	labID := r.URL.Query().Get("lab")
	level := r.URL.Query().Get("level")
	l, ok := labs.Get(labID)
	if !ok {
		http.NotFound(w, r)
		return
	}
	if level == "" {
		level = labs.Low
	}
	unlocked := s.store.HintsUnlocked(pid, labID, level)
	var hints []hintItem
	for i, h := range l.Hints[level] {
		it := hintItem{Idx: i, Num: i + 1, Unlocked: unlocked[i]}
		if it.Unlocked {
			it.Text = h
		}
		hints = append(hints, it)
	}
	s.rn.render(w, "source", view{
		Title: "Source", Player: p, Flash: s.flash(r),
		D: map[string]any{
			"lab": labID, "title": l.Title, "level": level,
			"src": l.Source[level], "hints": hints, "cost": s.hintCost(),
		},
	})
}

func (s *Server) hint(w http.ResponseWriter, r *http.Request) {
	pid := s.PlayerID(r)
	labID := r.FormValue("lab")
	level := r.FormValue("level")
	idx, _ := strconv.Atoi(r.FormValue("idx"))
	back := "/source?lab=" + urlEscape(labID) + "&level=" + urlEscape(level)
	l, ok := labs.Get(labID)
	if !ok || idx < 0 || idx >= len(l.Hints[level]) {
		http.Redirect(w, r, back+"&msg="+urlEscape("Unknown hint"), http.StatusSeeOther)
		return
	}
	cost := s.hintCost()
	outcome, err := s.store.UnlockHint(pid, labID, level, idx, cost, s.store.LedgerEpoch())
	switch {
	case errors.Is(err, ErrStaleEpoch):
		http.Redirect(w, r, back+"&msg="+urlEscape("Scoreboard was reset — unlock not applied, please retry"), http.StatusSeeOther)
	case errors.Is(err, ErrInsufficientFunds):
		http.Redirect(w, r, back+"&msg="+urlEscape("Not enough points to unlock this hint"), http.StatusSeeOther)
	case err != nil:
		http.Redirect(w, r, back+"&msg="+urlEscape("Could not unlock hint — please retry"), http.StatusSeeOther)
	case outcome == HintAlready:
		http.Redirect(w, r, back, http.StatusSeeOther)
	default:
		http.Redirect(w, r, back+"&msg="+urlEscape("Hint unlocked (-"+strconv.Itoa(cost)+")"), http.StatusSeeOther)
	}
}

func (s *Server) hintCost() int {
	c, _ := strconv.Atoi(s.store.Setting("hint_cost", "25"))
	return c
}

// ---- admin ----

func (s *Server) adminHome(w http.ResponseWriter, r *http.Request) {
	p, _ := s.store.PlayerByID(s.PlayerID(r))
	players, _ := s.store.ListPlayers()
	invites, _ := s.store.ListInvites()
	s.rn.render(w, "admin", view{
		Title: "Admin", Player: p, Flash: s.flash(r),
		D: map[string]any{"players": players, "invites": invites, "cost": s.hintCost()},
	})
}

func (s *Server) adminInvite(w http.ResponseWriter, r *http.Request) {
	code := randToken(5)
	s.store.CreateInvite(code, s.PlayerID(r))
	s.redirErr(w, r, "/admin", "Invite created: "+code)
}

func (s *Server) adminBan(w http.ResponseWriter, r *http.Request) {
	id, _ := strconv.ParseInt(r.FormValue("id"), 10, 64)
	s.store.SetBanned(id, r.FormValue("banned") == "1")
	http.Redirect(w, r, "/admin", http.StatusSeeOther)
}

func (s *Server) adminDelete(w http.ResponseWriter, r *http.Request) {
	id, _ := strconv.ParseInt(r.FormValue("id"), 10, 64)
	s.store.DeletePlayer(id)
	http.Redirect(w, r, "/admin", http.StatusSeeOther)
}

func (s *Server) adminResetScore(w http.ResponseWriter, r *http.Request) {
	if err := s.store.ResetScoreboard(); err != nil {
		s.redirErr(w, r, "/admin", "Reset failed — please retry")
		return
	}
	s.redirErr(w, r, "/admin", "Scoreboard reset")
}

func (s *Server) adminHintCost(w http.ResponseWriter, r *http.Request) {
	if c, err := strconv.Atoi(r.FormValue("cost")); err == nil && c >= 0 {
		s.store.SetSetting("hint_cost", strconv.Itoa(c))
	}
	s.redirErr(w, r, "/admin", "Saved")
}

func (s *Server) adminExportCSV(w http.ResponseWriter, r *http.Request) {
	rows, _ := s.store.Scoreboard()
	w.Header().Set("Content-Type", "text/csv")
	w.Header().Set("Content-Disposition", `attachment; filename="scoreboard.csv"`)
	cw := csv.NewWriter(w)
	cw.Write([]string{"rank", "player", "score", "solves"})
	for _, row := range rows {
		cw.Write([]string{strconv.Itoa(row.Rank), row.Username, strconv.Itoa(row.Score), strconv.Itoa(row.Solves)})
	}
	cw.Flush()
}
