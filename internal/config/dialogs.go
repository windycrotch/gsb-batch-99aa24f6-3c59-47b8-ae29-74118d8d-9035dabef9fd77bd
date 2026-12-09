package config

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
)

type ConversationDefaults struct {
	UI          string `yaml:"ui_language" json:"ui_language"`
	Programming string `yaml:"programming_language" json:"programming_language"`
	Comments    string `yaml:"script_language" json:"script_language"`
}

var programmingLanguageID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_+.#-]{0,31}$`)

// Normalize supplies the historical settings for configurations without these fields.
func (d ConversationDefaults) Normalize() (ConversationDefaults, error) {
	for _, lang := range []*string{&d.UI, &d.Comments} {
		*lang = strings.ToLower(strings.TrimSpace(*lang))
		switch *lang {
		case "":
			*lang = "ru"
		case "ru", "en":
		default:
			return d, fmt.Errorf("выберите ru или en для языка интерфейса и комментариев")
		}
	}
	d.Programming = strings.TrimSpace(d.Programming)
	if d.Programming == "" {
		d.Programming = "1c"
	}
	if !programmingLanguageID.MatchString(d.Programming) {
		return d, fmt.Errorf("укажите код языка программирования, например 1c или java")
	}
	return d, nil
}

// ServerToolRules contains explicit allow or deny decisions by upstream tool name.
type ServerToolRules map[string]bool

func ValidServerToolName(name string) bool {
	return name != "" && len(name) <= 256 && strings.TrimSpace(name) == name &&
		strings.IndexFunc(name, unicode.IsControl) < 0
}

func (r ServerToolRules) Validate() error {
	if len(r) > 256 {
		return fmt.Errorf("можно настроить не более 256 серверных инструментов")
	}
	for name := range r {
		if !ValidServerToolName(name) {
			return fmt.Errorf("некорректное имя серверного инструмента")
		}
	}
	return nil
}
