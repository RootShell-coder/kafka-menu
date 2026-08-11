package doctest

import (
	"bufio"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

type sizeLimit struct{ review, hard int }

var knownOversizedFiles = map[string]string{}

func TestHandwrittenFileSizes(t *testing.T) {
	root := filepath.Clean(filepath.Join("..", ".."))
	var reports []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if entry.IsDir() {
			if rel == ".git" || rel == "vendor" || rel == "web/node_modules" || rel == "web/assets/static" || strings.Contains(rel, "/migrations") {
				return filepath.SkipDir
			}
			return nil
		}
		limit, tracked := fileSizeLimit(rel)
		if !tracked {
			return nil
		}
		lines, err := countLines(path)
		if err != nil {
			return err
		}
		if lines <= limit.review {
			return nil
		}
		reports = append(reports, rel+": "+itoa(lines)+" lines (review "+itoa(limit.review)+", hard "+itoa(limit.hard)+")")
		if lines > limit.hard {
			if _, allowed := knownOversizedFiles[rel]; !allowed {
				t.Errorf("handwritten file exceeds hard limit: %s", reports[len(reports)-1])
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(reports)
	for _, report := range reports {
		t.Log(report)
	}
	for file := range knownOversizedFiles {
		if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(file))); err != nil {
			t.Errorf("stale oversized-file exception %s: %v", file, err)
		}
	}
}

func fileSizeLimit(path string) (sizeLimit, bool) {
	ext := strings.ToLower(filepath.Ext(path))
	test := strings.Contains(path, "_test.") || strings.Contains(path, "/scripts/")
	switch ext {
	case ".go":
		if test {
			return sizeLimit{700, 1000}, true
		}
		return sizeLimit{400, 700}, true
	case ".ts", ".mjs":
		if test {
			return sizeLimit{700, 1000}, true
		}
		return sizeLimit{350, 600}, true
	case ".css":
		return sizeLimit{500, 800}, true
	case ".md":
		return sizeLimit{700, 1200}, true
	default:
		return sizeLimit{}, false
	}
}

func countLines(path string) (int, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	buffer := make([]byte, 64*1024)
	scanner.Buffer(buffer, 4*1024*1024)
	count := 0
	for scanner.Scan() {
		count++
	}
	return count, scanner.Err()
}
func itoa(value int) string {
	if value == 0 {
		return "0"
	}
	digits := [20]byte{}
	position := len(digits)
	for value > 0 {
		position--
		digits[position] = byte('0' + value%10)
		value /= 10
	}
	return string(digits[position:])
}
