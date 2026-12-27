package acl

import "testing"

func scopedKeyUser(t *testing.T, rules ...string) *User {
	t.Helper()
	u := NewUser("scoped", false)
	for _, rule := range rules {
		if err := u.ApplyRule(rule); err != nil {
			t.Fatalf("ApplyRule(%q): %v", rule, err)
		}
	}
	return u
}

func TestUserKeyPatternsUseRedisGlob(t *testing.T) {
	u := scopedKeyUser(t, "on", "~cached:*", "~key:[ab]", `~lit\*`)

	if !u.CanAccessKey("cached:a/b/c") {
		t.Fatal("cached:* must match a key containing slashes")
	}
	if !u.CanAccessKey("cached:") {
		t.Fatal("cached:* must match the empty suffix")
	}
	if !u.CanAccessKey("key:a") || u.CanAccessKey("key:c") {
		t.Fatal("key:[ab] must behave as a character class")
	}
	if !u.CanAccessKey("lit*") || u.CanAccessKey("litx") {
		t.Fatal(`lit\* must match a literal star only`)
	}
	if u.CanAccessKey("secret:users") {
		t.Fatal("secret:users must not match any configured pattern")
	}
}

func TestUserChannelPatternsUseRedisGlob(t *testing.T) {
	u := scopedKeyUser(t, "on", "&news:*")

	if !u.CanAccessChannel("news:tech/ai") {
		t.Fatal("news:* must match a channel containing a slash")
	}
	if u.CanAccessChannel("sports:tech") {
		t.Fatal("sports:tech must not match news:*")
	}
}

func TestCommandGrantsDoNotGrantKeysOrChannels(t *testing.T) {
	commandsOnly := scopedKeyUser(t, "on", "+@all")
	if commandsOnly.CanAccessKey("any:key") || commandsOnly.CanAccessChannel("any:channel") {
		t.Fatal("command permissions must not imply key or channel access")
	}

	reset := scopedKeyUser(t, "on", "+@all", "resetkeys", "resetchannels")
	if reset.CanAccessKey("any:key") {
		t.Fatal("resetkeys must deny every key")
	}
	if reset.CanAccessChannel("any:channel") {
		t.Fatal("resetchannels must deny every channel")
	}

	revoked := scopedKeyUser(t, "on", "~cached:*", "&news:*", "resetkeys", "resetchannels")
	if revoked.CanAccessKey("cached:users") {
		t.Fatal("resetkeys after ~cached:* must deny cached:users")
	}
	if revoked.CanAccessChannel("news:tech") {
		t.Fatal("resetchannels after &news:* must deny news:tech")
	}
}
