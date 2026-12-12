package plugin_test

import (
	"context"
	"errors"
	"testing"

	"go.yaml.in/yaml/v3"

	pluginv1 "github.com/yoke-project/yoke/proto/yoke/plugin/v1"

	"github.com/yoke-project/yoke-sdk-go/base"
	"github.com/yoke-project/yoke-sdk-go/plugin"
)

// cameras is a Plugin with a family of two members, labelled, that stops unwatched, and a family it is
// not granted.
func cameras() plugin.Declaration {
	return plugin.Declaration{
		ID: "com.yoke.station.acquire",
		Streams: []plugin.Stream{
			{ID: "camera.video", Family: true, Instances: 2, MaxFrame: 4 << 20, Label: "image/jpeg", StopsUnwatched: true},
			{ID: "camera.audio", Family: true},
		},
		Capabilities: []plugin.Capability{
			{Name: "stream.video.publish", Governs: plugin.Object{Stream: "camera.video"}},
			{Name: "stream.audio.publish", Governs: plugin.Object{Stream: "camera.audio"}},
		},
	}
}

// startCameras starts the cameras' unit, granted camera.video alone.
func startCameras(t *testing.T, c *channel) *plugin.Unit {
	t.Helper()
	c.answer = func(req *pluginv1.RegisterRequest) *pluginv1.RegisterResponse {
		r := accept(req)
		r.Granted = &pluginv1.Surface{Capabilities: []string{"stream.video.publish"}, Streams: []string{"camera.video"}}
		return r
	}
	u, err := plugin.StartWith(context.Background(), cameras(), serve(t, c))
	if err != nil {
		t.Fatalf("the unit did not start: %v", err)
	}
	t.Cleanup(func() { u.Close() })
	return u
}

func codeOf(err error) string {
	var r *base.Refusal
	if errors.As(err, &r) {
		return r.Code
	}
	return ""
}

// std: yoke-sdk-go:the-plugin-library.24
func TestAFamilyIsDeclaredAndTheLibrarySaysItOffersFamilies(t *testing.T) {
	var got struct {
		Streams []map[string]any `yaml:"streams"`
	}
	if err := yaml.Unmarshal(cameras().Manifest(), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"id": "camera.video", "family": true, "instances": 2, "max_frame": 4 << 20, "label": "image/jpeg", "stops_unwatched": true}
	if len(got.Streams) != 2 || len(got.Streams[0]) != len(want) || len(got.Streams[1]) != 2 {
		t.Fatalf("the Manifest's streams are %v", got.Streams)
	}
	for k, v := range want {
		if got.Streams[0][k] != v {
			t.Errorf("%s is %v, want %v", k, got.Streams[0][k], v)
		}
	}
	var plain map[string]any
	yaml.Unmarshal(acquire().Manifest(), &plain)
	for _, s := range plain["streams"].([]any) {
		for _, key := range []string{"family", "instances", "label", "stops_unwatched"} {
			if _, said := s.(map[string]any)[key]; said {
				t.Errorf("a stream that is no family says %s", key)
			}
		}
	}
	c := &channel{}
	startCameras(t, c)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.requests[0].GetFamilies() {
		t.Error("the registration does not say the library offers families")
	}
}

// std: yoke-sdk-go:the-plugin-library.25
func TestAnOfferIsCheckedInTheCoresOrderAndSent(t *testing.T) {
	c := &channel{}
	u := startCameras(t, c)
	until(t, "the Session opening", func() bool { return len(c.got()) > 0 })
	o, err := u.Offer("camera.video", "usb-1-2", plugin.Offer{})
	if err != nil || o != (plugin.Offered{Stream: "camera.video.usb-1-2", Family: "camera.video", Key: "usb-1-2", MaxFrame: 4 << 20, Label: "image/jpeg"}) {
		t.Fatalf("the offer gave %+v, %v", o, err)
	}
	for _, r := range []struct {
		family, key string
		offer       plugin.Offer
		code        string
	}{
		{"camera.still", "usb-1", plugin.Offer{}, "scope.undeclared"},
		{"camera.audio", "mic-1", plugin.Offer{}, "scope.withheld"},
		{"camera.video", "USB_1", plugin.Offer{}, "stream.member.key"},
		{"camera.video", "usb-1-2", plugin.Offer{}, "stream.member.offered"},
		{"camera.video", "usb-2", plugin.Offer{MaxFrame: 4<<20 + 1}, "stream.member.max_frame"},
		{"camera.video", "usb-2", plugin.Offer{Label: "image\tjpeg"}, "stream.member.label"},
	} {
		if _, err := u.Offer(r.family, r.key, r.offer); codeOf(err) != r.code {
			t.Errorf("offering %s.%s gave %v, want %s", r.family, r.key, err, r.code)
		}
	}
	if o, err := u.Offer("camera.video", "usb-2", plugin.Offer{MaxFrame: 1 << 20, Label: "video/h264"}); err != nil || o.MaxFrame != 1<<20 || o.Label != "video/h264" {
		t.Errorf("the second offer gave %+v, %v", o, err)
	}
	if _, err := u.Offer("camera.video", "usb-3", plugin.Offer{}); codeOf(err) != "stream.family.full" {
		t.Errorf("a third offer gave %v", err)
	}
	var sent []*pluginv1.SessionMessage_StreamOffer
	until(t, "two offers sent", func() bool {
		sent = nil
		for _, e := range c.got() {
			if o := e.GetSession().GetStreamOffer(); o != nil {
				sent = append(sent, o)
			}
		}
		return len(sent) == 2
	})
	if sent[0].GetKey() != "usb-1-2" || sent[0].GetMaxFrame() != 0 || sent[0].GetLabel() != "" ||
		sent[1].GetKey() != "usb-2" || sent[1].GetMaxFrame() != 1<<20 || sent[1].GetLabel() != "video/h264" {
		t.Errorf("the Core was sent %v", sent)
	}
	if offers := u.Offers(); len(offers) != 2 || offers[0].Stream != "camera.video.usb-1-2" || offers[1].Stream != "camera.video.usb-2" {
		t.Errorf("the unit offers %+v", offers)
	}
}

// std: yoke-sdk-go:the-plugin-library.26
func TestAWithdrawalIsSentAndEndsTheMember(t *testing.T) {
	c := &channel{}
	u := startCameras(t, c)
	until(t, "the Session opening", func() bool { return len(c.got()) > 0 })
	if _, err := u.Offer("camera.video", "usb-1", plugin.Offer{}); err != nil {
		t.Fatal(err)
	}
	tr := listening(t)
	c.send(activate("c-1", "camera.video.usb-1", pluginv1.Control_Activate_TRANSPORT_ORDERED, tr.orderedPath))
	acked(t, c, "c-1")
	handed[plugin.Activated](t, u)
	if err := u.Emit("camera.video.usb-1", []byte("frame")); err != nil {
		t.Fatalf("emitting on the member gave %v", err)
	}
	if err := u.Withdraw("camera.video", "usb-1"); err != nil {
		t.Fatalf("the withdrawal gave %v", err)
	}
	until(t, "the withdrawal sent", func() bool {
		for _, e := range c.got() {
			if w := e.GetSession().GetStreamWithdraw(); w.GetFamily() == "camera.video" && w.GetKey() == "usb-1" {
				return true
			}
		}
		return false
	})
	if err := u.Emit("camera.video.usb-1", []byte("late")); codeOf(err) != "stream.inactive" {
		t.Errorf("emitting after the withdrawal gave %v", err)
	}
	if err := u.Withdraw("camera.video", "usb-1"); codeOf(err) != "stream.member.unknown" {
		t.Errorf("withdrawing again gave %v", err)
	}
	if len(u.Offers()) != 0 {
		t.Errorf("the unit still offers %+v", u.Offers())
	}
	if _, err := u.Offer("camera.video", "usb-1", plugin.Offer{}); err != nil {
		t.Errorf("offering the key again gave %v", err)
	}
}
