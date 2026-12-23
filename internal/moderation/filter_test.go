package moderation

import "testing"

func TestFilter(t *testing.T) {
	t.Setenv("BLOCKED_KEYWORDS", "")
	f := FromEnv()
	for _, bad := range []string{"FoRBiddEn_sEcREt", "含违法测试词的样本", "[BAN_TEST_WORD]"} {
		if !f.Blocked([]string{"first", bad}) {
			t.Fatal("missed keyword")
		}
	}
	t.Setenv("BLOCKED_KEYWORDS", ", abcd , ab,文本")
	f = FromEnv()
	if !f.Blocked([]string{"aB"}) || f.Blocked([]string{"a", "b", "forbidden_secret"}) {
		t.Fatal("custom rules")
	}
}
