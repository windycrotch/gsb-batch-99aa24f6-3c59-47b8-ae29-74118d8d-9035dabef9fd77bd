package ui

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"freud/internal/service"
)

type includeFileEntry struct {
	RelPath       string
	Size          int64
	SizeFormatted string
	SearchKey     string
}

type includesViewData struct {
	basePageData
	IncludesDir     string
	Files           []includeFileEntry
	SelectedRel     string
	SelectedSize    string
	RawContent      string
	BaseSHA256      string
	EditMode        bool
	EditContent     string
	ShowNew         bool
	NewPath         string
	NewContent      string
	CanWebEdit      bool
	SyncEnabled     bool
	WebEditDisabled string
	FlashMsg        string
	FlashErr        string
	Lines           []codeLine
	ReadErr         string
}

func (s *Server) buildIncludesViewData(r *http.Request, selected string) (includesViewData, error) {
	stats, err := s.store.GetRunStats(r.Context())
	if err != nil {
		return includesViewData{}, err
	}

	files, err := listIncludeFiles(s.cfg.IncludesDir)
	if err != nil {
		return includesViewData{}, err
	}

	selected = strings.TrimSpace(selected)
	if selected == "" && len(files) > 0 {
		selected = files[0].RelPath
	}

	canEdit, syncOn, _, reason := s.webEditState(r)

	data := includesViewData{
		basePageData:    s.newBaseData(r, "Includes", "includes", stats.Running),
		IncludesDir:     s.cfg.IncludesDir,
		Files:           files,
		SelectedRel:     selected,
		CanWebEdit:      canEdit,
		SyncEnabled:     syncOn,
		WebEditDisabled: reason,
		FlashMsg:        r.URL.Query().Get("msg"),
		FlashErr:        r.URL.Query().Get("err"),
	}

	if selected != "" {
		content, size, readErr := readIncludeFileSafe(s.cfg.IncludesDir, selected)
		if readErr != nil {
			data.ReadErr = readErr.Error()
		} else {
			norm := service.NormalizeLF(content)
			data.SelectedSize = formatHumanBytes(size)
			data.RawContent = norm
			data.EditContent = norm
			data.BaseSHA256 = service.ContentSHA256(norm)
			data.Lines = HighlightByFilename(selected, norm)
		}
	}

	return data, nil
}

func (s *Server) handleIncludes(w http.ResponseWriter, r *http.Request) {
	data, err := s.buildIncludesViewData(r, r.URL.Query().Get("file"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPage(w, "includes", data)
}

func (s *Server) handleCreateInclude(w http.ResponseWriter, r *http.Request) {
	if !s.requireWebEdit(w, r) {
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form body", http.StatusBadRequest)
		return
	}
	relPath := strings.TrimSpace(r.FormValue("path"))
	content := service.NormalizeLF(r.FormValue("content"))

	_, cleanPath, size, err := service.SaveIncludeWithMode(s.cfg.IncludesDir, relPath, content, service.WriteModeCreateOnly, "")
	if err != nil {
		data, viewErr := s.buildIncludesViewData(r, "")
		if viewErr != nil {
			http.Error(w, viewErr.Error(), http.StatusInternalServerError)
			return
		}
		data.ShowNew = true
		data.NewPath = relPath
		data.NewContent = content
		data.FlashErr = err.Error()
		s.renderPage(w, "includes", data)
		return
	}

	_ = s.store.RecordAudit(r.Context(), s.actorName(r), "INCLUDE_SAVED", cleanPath, "dream", fmt.Sprintf("action=created, size=%d", size))
	http.Redirect(w, r, "/includes?file="+url.QueryEscape(cleanPath)+"&msg="+url.QueryEscape("Created "+cleanPath), http.StatusSeeOther)
}

func (s *Server) handleSaveInclude(w http.ResponseWriter, r *http.Request) {
	if !s.requireWebEdit(w, r) {
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form body", http.StatusBadRequest)
		return
	}
	relPath := strings.TrimSpace(r.FormValue("path"))
	content := service.NormalizeLF(r.FormValue("content"))
	baseSHA := strings.TrimSpace(r.FormValue("base_sha256"))

	_, cleanPath, size, err := service.SaveIncludeWithMode(s.cfg.IncludesDir, relPath, content, service.WriteModeOptimistic, baseSHA)
	if err != nil {
		data, viewErr := s.buildIncludesViewData(r, relPath)
		if viewErr != nil {
			http.Error(w, viewErr.Error(), http.StatusInternalServerError)
			return
		}
		data.EditMode = true
		data.EditContent = content
		if baseSHA != "" {
			data.BaseSHA256 = baseSHA
		}
		data.FlashErr = err.Error()
		s.renderPage(w, "includes", data)
		return
	}

	_ = s.store.RecordAudit(r.Context(), s.actorName(r), "INCLUDE_SAVED", cleanPath, "dream", fmt.Sprintf("action=updated, size=%d", size))
	http.Redirect(w, r, "/includes?file="+url.QueryEscape(cleanPath)+"&msg="+url.QueryEscape("Saved "+cleanPath), http.StatusSeeOther)
}

func (s *Server) handleDeleteInclude(w http.ResponseWriter, r *http.Request) {
	if !s.requireWebEdit(w, r) {
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form body", http.StatusBadRequest)
		return
	}
	relPath := strings.TrimSpace(r.FormValue("path"))
	cleanPath, err := service.DeleteInclude(s.cfg.IncludesDir, relPath)
	if err != nil {
		http.Redirect(w, r, "/includes?file="+url.QueryEscape(relPath)+"&err="+url.QueryEscape(err.Error()), http.StatusSeeOther)
		return
	}
	_ = s.store.RecordAudit(r.Context(), s.actorName(r), "INCLUDE_DELETED", cleanPath, "dream", "")
	http.Redirect(w, r, "/includes?msg="+url.QueryEscape("Deleted "+cleanPath), http.StatusSeeOther)
}

func listIncludeFiles(dir string) ([]includeFileEntry, error) {
	raw, err := service.ListIncludes(dir)
	if err != nil {
		return nil, err
	}
	files := make([]includeFileEntry, 0, len(raw))
	for _, f := range raw {
		files = append(files, includeFileEntry{
			RelPath:       f.Path,
			Size:          f.Size,
			SizeFormatted: formatHumanBytes(f.Size),
			SearchKey:     strings.ToLower(f.Path),
		})
	}
	return files, nil
}

func readIncludeFileSafe(dir, rel string) (string, int64, error) {
	inc, err := service.ReadInclude(dir, rel)
	if err != nil {
		return "", 0, err
	}
	return inc.Content, inc.Size, nil
}
