package exprx

import (
	"strings"
	"testing"
	"time"
)

func TestSprintfRejectsOversizedWidthBeforeAllocating(t *testing.T) {
	started := time.Now()
	_, err := EvalExpr(`sprintf("%999999999s", "a")`, map[string]any{}, false)
	if err == nil {
		t.Fatal("sprintf accepted a width that would allocate ~1 GB")
	}
	if !strings.Contains(err.Error(), "expression limit") {
		t.Fatalf("error = %v, want an expression-limit error", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("rejection took %v; the width must be checked before fmt allocates", elapsed)
	}
}

func TestSprintfRejectsOversizedPrecision(t *testing.T) {
	if _, err := EvalExpr(`sprintf("%.999999999f", 1.0)`, map[string]any{}, false); err == nil {
		t.Fatal("sprintf accepted an oversized precision")
	}
}

func TestSprintfRejectsOversizedWidthBehindArgumentIndex(t *testing.T) {
	if _, err := EvalExpr(`sprintf("%[1]999999999s", "a")`, map[string]any{}, false); err == nil {
		t.Fatal("sprintf accepted an oversized width behind an argument index")
	}
	if _, err := EvalExpr(`sprintf("%[2]*[1]s", "a", 999999999)`, map[string]any{}, false); err == nil {
		t.Fatal("sprintf accepted an oversized dynamic width selected by argument index")
	}
}

func TestSprintfStillFormatsWithinTheCeiling(t *testing.T) {
	got, err := EvalExpr(`sprintf("%05.2f", 3.14159)`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("sprintf: %v", err)
	}
	if got != "03.14" {
		t.Fatalf("sprintf = %q, want %q", got, "03.14")
	}
}

func TestExprSourceLengthCeiling(t *testing.T) {
	src := strings.Repeat("1 + ", DefaultMaxExprSourceBytes/4+1) + "1"
	if _, err := EvalExpr(src, map[string]any{}, false); err == nil {
		t.Fatal("an expression over the source ceiling was accepted")
	}
	if err := CheckExprSyntax(src); err == nil {
		t.Fatal("CheckExprSyntax accepted an expression over the source ceiling")
	}
}

func TestLiteralRangeCeiling(t *testing.T) {
	if _, err := EvalExpr(`1..100000`, map[string]any{}, false); err == nil {
		t.Fatal("a 100000-item range was accepted")
	}
	got, err := EvalExpr(`len(1..10)`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("small range: %v", err)
	}
	if got != 10 {
		t.Fatalf("len(1..10) = %v, want 10", got)
	}
}

func TestRepeatCountCeiling(t *testing.T) {
	if _, err := EvalExpr(`repeat("x", 100000)`, map[string]any{}, false); err == nil {
		t.Fatal("a 100000-count repeat was accepted")
	}
	got, err := EvalExpr(`repeat("ab", 3)`, map[string]any{}, false)
	if err != nil {
		t.Fatalf("small repeat: %v", err)
	}
	if got != "ababab" {
		t.Fatalf("repeat = %v", got)
	}
}

func TestNestingDepthCeiling(t *testing.T) {
	var b strings.Builder
	for i := 0; i < DefaultMaxExprDepth+5; i++ {
		b.WriteString("[")
	}
	b.WriteString("1")
	for i := 0; i < DefaultMaxExprDepth+5; i++ {
		b.WriteString("]")
	}
	if _, err := EvalExpr(b.String(), map[string]any{}, false); err == nil {
		t.Fatal("an expression over the nesting ceiling was accepted")
	}
}

func TestDeepButAllowedExpressionCompiles(t *testing.T) {
	var b strings.Builder
	for i := 0; i < DefaultMaxExprDepth-2; i++ {
		b.WriteString("[")
	}
	b.WriteString("1")
	for i := 0; i < DefaultMaxExprDepth-2; i++ {
		b.WriteString("]")
	}
	if _, err := EvalExpr(b.String(), map[string]any{}, false); err != nil {
		t.Fatalf("allowed nesting rejected: %v", err)
	}
}
