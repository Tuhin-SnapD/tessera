package main

import "testing"

func TestParseListenAddrHonorsHost(t *testing.T) {
	got, err := parseListenAddr("127.0.0.1:20160")
	if err != nil {
		t.Fatal(err)
	}
	if got != "127.0.0.1:20160" {
		t.Fatalf("parseListenAddr = %q, want host preserved", got)
	}
}

func TestParseListenAddrRejectsAddressesWithoutHostPort(t *testing.T) {
	for _, addr := range []string{"20161", "127.0.0.1", "127.0.0.1:", "127.0.0.1:notaport"} {
		if _, err := parseListenAddr(addr); err == nil {
			t.Fatalf("parseListenAddr(%q) unexpectedly succeeded", addr)
		}
	}
}
