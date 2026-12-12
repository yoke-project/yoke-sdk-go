package iface_test

import (
	"context"
	"testing"
	"time"

	interfacev1 "github.com/yoke-project/yoke/proto/yoke/interface/v1"

	"github.com/yoke-project/yoke-sdk-go/iface"
)

// std: yoke-sdk-go:the-interface-library.13
func TestAMemberOfAFamilyIsSeenWithItsLabelAndStartedByItsName(t *testing.T) {
	member := &interfacev1.OfferedStream{Stream: "camera.video.usb-1-2", Family: "camera.video", Label: "image/jpeg"}
	o := opening(1)
	o.Picture.Records[0].GetUnit().Observed = &interfacev1.UnitRecord_Observed{Offered: []*interfacev1.OfferedStream{member}}
	offered := &interfacev1.CoreFrame{Call: "standing", Carries: &interfacev1.CoreFrame_Event{Event: &interfacev1.Event{Seq: 5, Type: "unit.stream.offered",
		Detail: []byte(`{"family":"camera.video","label":"image/jpeg","stream":"camera.video.usb-1-2"}`)}}}
	c := &core{opening: o, standing: []*interfacev1.CoreFrame{offered}, answer: answerAll(nil)}
	a := attach(t, c)
	got := a.Picture.GetRecords()[0].GetUnit().GetObserved().GetOffered()
	if len(got) != 1 || got[0].GetStream() != member.Stream || got[0].GetFamily() != member.Family || got[0].GetLabel() != member.Label {
		t.Errorf("the picture's unit offers %v", got)
	}
	e, err := a.Standing.Next()
	if err != nil || e.GetEvent().GetType() != "unit.stream.offered" || string(e.GetEvent().GetDetail()) != string(offered.GetEvent().GetDetail()) {
		t.Errorf("the standing subscription carried %v, %v", e, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := a.StartStream(ctx, "acquire", member.Stream); err != nil {
		t.Fatal(err)
	}
	d, err := a.SubscribeStream(ctx, "acquire", member.Stream)
	if err != nil {
		t.Fatal(err)
	}
	d.Release(ctx)
	var named []string
	for _, r := range c.seen() {
		switch iface.Name(r) {
		case "stream.start":
			named = append(named, r.GetStreamStart().GetStream())
		case "stream.subscribe":
			named = append(named, r.GetStreamSubscribe().GetStream())
		}
	}
	if len(named) != 2 || named[0] != member.Stream || named[1] != member.Stream {
		t.Errorf("the Core was asked for %v", named)
	}
}
