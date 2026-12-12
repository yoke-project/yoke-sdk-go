// Package plugin is the library a Plugin unit is written with.
//
// One declaration is both the Manifest the library generates and the surface its registration claims,
// so the two cannot be written apart. Starting a unit performs the first acts in their order: read the
// environment, bind the unit's own socket, register, open the Session — and then beats on the terms the
// Core assigned, repeating the author's last health report. Everything the Session brings is surfaced,
// its end included: a Session that ends ends the incarnation, and the library never reconnects, never
// retries an admission, never polls, never creates a stream's transport and never chooses a severity or
// a grade.
package plugin

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	pluginv1 "github.com/yoke-project/yoke/proto/yoke/plugin/v1"

	"github.com/yoke-project/yoke-sdk-go/base"
	"github.com/yoke-project/yoke-sdk-go/internal/ring"
)

// SDKLine is what this library says it is, at admission.
const SDKLine = base.SDKLine

// Declaration is what a Plugin says about itself: what is true of the binary wherever it runs.
type Declaration struct {
	ID           string
	Needs        []string // `<class>` or `<class>:<name>`
	Streams      []Stream
	Commands     []string
	Queries      []string
	Occurrences  []string
	Capabilities []Capability
	// Uses is, for each `unit` need, what the Plugin uses of the unit bound to it: questions it asks and
	// streams it follows, in that unit's vocabulary. There are no commands: a unit never instructs another.
	Uses map[string]Use
	// Rewrites names the `secret` needs whose value the unit replaces itself, with Rewrite.
	Rewrites []string
}

// Use is what a Plugin uses of one unit need.
type Use struct {
	Questions, Streams []string
}

// Stream is a stream the Plugin may publish, and what its data tolerates.
type Stream struct {
	ID               string
	ToleratesLoss    bool
	ToleratesReorder bool
	// MaxFrame is the largest payload the stream emits, in bytes; zero is the Core's default, 1 MiB.
	MaxFrame int64
	// Family makes the stream a kind rather than a stream: its members, <ID>.<key>, are offered while the
	// unit runs, with Offer, and each is started and emitted on as any stream.
	Family bool
	// Instances is how many members a family may have offered at once; zero is the Core's default, 8.
	Instances int
	// Label is what the data is, as a media type: printable ASCII, at most 64 bytes. The Core carries it
	// to clients and never reads it.
	Label string
	// StopsUnwatched has the Core stop the stream, or a family's member, when it flows with nobody
	// receiving it.
	StopsUnwatched bool
}

// Capability is what an operator may grant, governing exactly one object.
type Capability struct {
	Name    string
	Governs Object
}

// Object is the one thing a capability governs: set exactly one field.
type Object struct {
	Stream, Command, Query, Occurrence, Surface string
	// Use is a question or a stream of a `unit` need, named in Uses.
	Use *UseObject
}

// UseObject is a question or a stream a Plugin uses through a `unit` need: set Query or Stream.
type UseObject struct {
	Need, Query, Stream string
}

// Manifest is the document the declaration generates.
func (d Declaration) Manifest() []byte {
	type entry struct {
		ID               string `yaml:"id"`
		ToleratesLoss    bool   `yaml:"tolerates_loss,omitempty"`
		ToleratesReorder bool   `yaml:"tolerates_reorder,omitempty"`
		MaxFrame         int64  `yaml:"max_frame,omitempty"`
		Family           bool   `yaml:"family,omitempty"`
		Instances        int    `yaml:"instances,omitempty"`
		Label            string `yaml:"label,omitempty"`
		StopsUnwatched   bool   `yaml:"stops_unwatched,omitempty"`
	}
	type use struct {
		Need   string `yaml:"need"`
		Query  string `yaml:"query,omitempty"`
		Stream string `yaml:"stream,omitempty"`
	}
	type governs struct {
		Stream     string `yaml:"stream,omitempty"`
		Command    string `yaml:"command,omitempty"`
		Query      string `yaml:"query,omitempty"`
		Occurrence string `yaml:"occurrence,omitempty"`
		Surface    string `yaml:"surface,omitempty"`
		Use        *use   `yaml:"use,omitempty"`
	}
	type uses struct {
		Questions []string `yaml:"questions,omitempty"`
		Streams   []string `yaml:"streams,omitempty"`
	}
	type capability struct {
		Name    string  `yaml:"name"`
		Governs governs `yaml:"governs"`
	}
	ids := func(list []string) []entry {
		var out []entry
		for _, id := range list {
			out = append(out, entry{ID: id})
		}
		return out
	}
	m := struct {
		Manifest     int             `yaml:"manifest"`
		ID           string          `yaml:"id"`
		Protocol     int             `yaml:"protocol"`
		Needs        []string        `yaml:"needs,omitempty"`
		Streams      []entry         `yaml:"streams,omitempty"`
		Commands     []entry         `yaml:"commands,omitempty"`
		Queries      []entry         `yaml:"queries,omitempty"`
		Occurrences  []entry         `yaml:"occurrences,omitempty"`
		Uses         map[string]uses `yaml:"uses,omitempty"`
		Rewrites     []string        `yaml:"rewrites,omitempty"`
		Capabilities []capability    `yaml:"capabilities,omitempty"`
	}{Rewrites: d.Rewrites, Manifest: 1, ID: d.ID, Protocol: base.PluginContract, Needs: d.Needs,
		Commands: ids(d.Commands), Queries: ids(d.Queries), Occurrences: ids(d.Occurrences)}
	for _, s := range d.Streams {
		m.Streams = append(m.Streams, entry{ID: s.ID, ToleratesLoss: s.ToleratesLoss, ToleratesReorder: s.ToleratesReorder, MaxFrame: s.MaxFrame,
			Family: s.Family, Instances: s.Instances, Label: s.Label, StopsUnwatched: s.StopsUnwatched})
	}
	for need, u := range d.Uses {
		if m.Uses == nil {
			m.Uses = map[string]uses{}
		}
		m.Uses[need] = uses{Questions: u.Questions, Streams: u.Streams}
	}
	for _, c := range d.Capabilities {
		g := governs{Stream: c.Governs.Stream, Command: c.Governs.Command, Query: c.Governs.Query, Occurrence: c.Governs.Occurrence, Surface: c.Governs.Surface}
		if u := c.Governs.Use; u != nil {
			g.Use = &use{Need: u.Need, Query: u.Query, Stream: u.Stream}
		}
		m.Capabilities = append(m.Capabilities, capability{Name: c.Name, Governs: g})
	}
	b, _ := yaml.Marshal(m)
	return b
}

// surface is what the registration claims: the declaration again, from the same value.
func (d Declaration) surface() *pluginv1.Surface {
	s := &pluginv1.Surface{Commands: d.Commands, Queries: d.Queries, Occurrences: d.Occurrences}
	for _, c := range d.Capabilities {
		s.Capabilities = append(s.Capabilities, c.Name)
	}
	for _, st := range d.Streams {
		s.Streams = append(s.Streams, st.ID)
	}
	return s
}

// Scope is five lists: what was granted, or what was withheld.
type Scope struct {
	Capabilities, Streams, Commands, Queries, Occurrences []string
}

func scopeOf(s *pluginv1.Surface) Scope {
	return Scope{Capabilities: s.GetCapabilities(), Streams: s.GetStreams(), Commands: s.GetCommands(), Queries: s.GetQueries(),
		Occurrences: s.GetOccurrences()}
}

// Admission is what the Core answered.
type Admission struct {
	Restricted bool
	Granted    Scope
	Withheld   Scope // item by item
}

// Events the library surfaces, in the order it received them.
type (
	// Command is an instruction the Core sent, to be acknowledged.
	Command struct {
		ID      string
		Type    string
		Payload []byte
	}
	// Question is a query the Core asked, to be answered. The Core states who asked, the instant the
	// asker stops waiting and the chain the question belongs to; the unit states none of them. A unit
	// asking on a need's channel while it answers names ID as the cause.
	Question struct {
		ID      string
		Type    string
		Payload []byte
		// Asker is `unit:<unit>`, `channel:<name>` or `operator:<person>`.
		Asker    string
		Deadline time.Time
		// Chain is the chain's identity, 32 lower-case hex digits.
		Chain string
	}
	// Activated says a stream may now be emitted on, and where.
	Activated struct {
		Stream    string
		Transport string
		Address   string
	}
	// Stopped says a stream may no longer be emitted on.
	Stopped struct{ Stream string }
	// Refused is an error the Core answered a message with.
	Refused struct {
		Correlation string
		Err         error
	}
	// Ended is the end of the Session: closed by this unit, or revoked by the Core. Nothing follows it.
	Ended struct {
		Closed bool
		Cause  string // for a revocation: liveness lost, plugin disabled, scope exceeded, protocol failure
		Line   string
	}
)

// Unit is a started unit and its Session.
type Unit struct {
	admission Admission
	conn      interface{ Close() error }
	listener  net.Listener
	stream    pluginv1.Session_OpenClient
	envelopes *base.Envelopes
	events    chan any
	done      chan struct{}
	cancel    context.CancelFunc

	mu     sync.Mutex
	active map[string]*emitting
	// families are the declaration's families, by identifier, and offered the members offered now.
	families  map[string]Stream
	offered   map[string]Offered
	ended     bool
	closing   bool
	endedOnce sync.Once

	// The author's last health report, which every beat repeats; none until one. Held while a report is
	// read and sent, so a beat never sends a report older than one the author has already sent.
	reporting sync.Mutex
	health    *pluginv1.Health
}

// nameTheProcess names the process after its executable. The Core starts a unit through the descriptor it
// took the executable's digest through, and the kernel names a process after the path executed —
// /proc/self/fd/3, so 3 in every list of processes and in the journal. The name is the executable's, from
// the first argument the Core passes, cut to the kernel's 15 bytes; where it cannot be written, nothing is
// said.
func nameTheProcess() {
	if len(os.Args) == 0 {
		return
	}
	name := filepath.Base(os.Args[0])
	if len(name) > 15 {
		name = name[:15]
	}
	_ = os.WriteFile("/proc/self/comm", []byte(name), 0)
}

// Start starts a unit from its environment.
func Start(ctx context.Context, d Declaration) (*Unit, error) { return StartWith(ctx, d, os.Getenv) }

// StartWith starts a unit from the environment getenv reads: bind, register, open the Session. A refusal
// is returned with its stage and code, and nothing is tried again.
func StartWith(ctx context.Context, d Declaration, getenv func(string) string) (*Unit, error) {
	env, err := base.Environment(getenv)
	if err != nil {
		return nil, err
	}
	nameTheProcess()
	// Bind before registering: registered and unreachable is the one order that is wrong.
	os.Remove(env.Bind)
	listener, err := net.Listen("unix", env.Bind)
	if err != nil {
		return nil, fmt.Errorf("the unit's socket %s cannot be bound: %w", env.Bind, err)
	}
	conn, err := base.Dial(env.Socket)
	if err != nil {
		listener.Close()
		return nil, err
	}
	resp, err := pluginv1.NewRegisterClient(conn).Register(ctx, &pluginv1.RegisterRequest{
		Plugin: env.Plugin, Unit: env.Unit, Token: env.Token, Protocol: uint32(base.PluginContract),
		Language: "go", SdkLine: SDKLine, Declared: d.surface(),
		// This library offers a family's members, so a Manifest may declare a family.
		Families: true,
		// This library writes the shared ring, so a stream of it that tolerates loss may be carried there.
		Transports: []pluginv1.Control_Activate_Transport{pluginv1.Control_Activate_TRANSPORT_SHARED_OBJECT,
			pluginv1.Control_Activate_TRANSPORT_ORDERED_STREAM, pluginv1.Control_Activate_TRANSPORT_FRAMED_STREAM},
	})
	if err != nil {
		conn.Close()
		listener.Close()
		return nil, err
	}
	if resp.Outcome == pluginv1.RegisterResponse_OUTCOME_REFUSED {
		conn.Close()
		listener.Close()
		return nil, &base.Refusal{Code: resp.Code, Message: resp.Message, Stage: stageName(resp.Stage)}
	}
	sessionCtx, cancel := context.WithCancel(context.Background())
	stream, err := pluginv1.NewSessionClient(conn).Open(sessionCtx)
	if err != nil {
		cancel()
		conn.Close()
		listener.Close()
		return nil, err
	}
	u := &Unit{
		admission: Admission{Restricted: resp.Outcome == pluginv1.RegisterResponse_OUTCOME_ACCEPTED_WITH_RESTRICTIONS, Granted: scopeOf(resp.Granted), Withheld: scopeOf(resp.Withheld)},
		conn:      conn, listener: listener, stream: stream, envelopes: base.NewEnvelopes(resp.SessionId),
		events: make(chan any, 64), done: make(chan struct{}), cancel: cancel, active: map[string]*emitting{},
		families: map[string]Stream{}, offered: map[string]Offered{},
	}
	for _, s := range d.Streams {
		if s.Family {
			u.families[s.ID] = s
		}
	}
	if err := u.send(&pluginv1.Envelope{Payload: &pluginv1.Envelope_Session{Session: &pluginv1.SessionMessage{Kind: &pluginv1.SessionMessage_Open_{Open: &pluginv1.SessionMessage_Open{}}}}}); err != nil {
		u.finish(Ended{Cause: "protocol failure", Line: err.Error()})
		return nil, err
	}
	go u.receive()
	go u.beat(resp.Heartbeat.GetInterval().AsDuration())
	return u, nil
}

func stageName(s pluginv1.Stage) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(s.String(), "STAGE_")), "_", " ")
}

// Admission is what the Core answered the registration with.
func (u *Unit) Admission() Admission { return u.admission }

// Events are what the Session brings, in order; the last is an Ended.
func (u *Unit) Events() <-chan any { return u.events }

// Done is closed when the Session has ended. The incarnation is over: the process should finish.
func (u *Unit) Done() <-chan struct{} { return u.done }

func (u *Unit) send(e *pluginv1.Envelope) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.ended {
		return &base.Refusal{Code: "session.revoked", Message: "the Session has ended"}
	}
	return u.stream.Send(u.envelopes.Seal(e))
}

func (u *Unit) answer(to string, e *pluginv1.Envelope) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.ended {
		return &base.Refusal{Code: "session.revoked", Message: "the Session has ended"}
	}
	return u.stream.Send(u.envelopes.Answer(to, e))
}

// beat repeats the author's last health report at the interval the Core assigned, until the Session
// ends. Before the author's first report it sends nothing: a grade is the author's statement, and a unit
// that never reports loses its liveness as a unit that sends nothing does.
func (u *Unit) beat(interval time.Duration) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-u.done:
			return
		case <-ticker.C:
			u.reporting.Lock()
			if last := u.health; last != nil {
				u.send(&pluginv1.Envelope{Payload: &pluginv1.Envelope_Health{Health: &pluginv1.Health{Grade: last.Grade, Line: last.Line}}})
			}
			u.reporting.Unlock()
		}
	}
}

func (u *Unit) receive() {
	for {
		e, err := u.stream.Recv()
		if err != nil {
			u.mu.Lock()
			closing := u.closing
			u.mu.Unlock()
			if closing {
				u.finish(Ended{Closed: true})
			} else {
				u.finish(Ended{Cause: "liveness lost", Line: "the Session's stream ended: " + err.Error()})
			}
			return
		}
		switch {
		case e.GetSession().GetRevoked() != nil:
			r := e.GetSession().GetRevoked()
			cause := strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(r.Cause.String(), "CAUSE_")), "_", " ")
			u.finish(Ended{Cause: cause, Line: r.Line})
			return
		case e.GetControl().GetCommand() != nil:
			c := e.GetControl().GetCommand()
			u.events <- Command{ID: e.MessageId, Type: c.Type, Payload: c.Payload}
		case e.GetControl().GetActivate() != nil:
			a := e.GetControl().GetActivate()
			act := Activated{Stream: a.Stream, Transport: a.Transport.String(), Address: a.Address}
			flow, err := connect(a)
			if err != nil {
				u.answer(e.MessageId, ack(pluginv1.Ack_OUTCOME_FAILED, err.Error()))
				continue
			}
			u.mu.Lock()
			if former := u.active[a.Stream]; former != nil {
				former.close()
			}
			u.active[a.Stream] = flow
			u.mu.Unlock()
			u.answer(e.MessageId, ack(pluginv1.Ack_OUTCOME_DONE, ""))
			u.events <- act
		case e.GetControl().GetStop() != nil:
			stream := e.GetControl().GetStop().Stream
			u.mu.Lock()
			if flow := u.active[stream]; flow != nil {
				flow.close()
			}
			delete(u.active, stream)
			u.mu.Unlock()
			u.answer(e.MessageId, ack(pluginv1.Ack_OUTCOME_DONE, ""))
			u.events <- Stopped{Stream: stream}
		case e.GetQuery().GetQuestion() != nil:
			q := e.GetQuery().GetQuestion()
			u.events <- Question{ID: e.MessageId, Type: q.Type, Payload: q.Payload, Asker: q.GetAsker(),
				Deadline: time.UnixMilli(int64(q.GetDeadline())), Chain: q.GetChain()}
		case e.GetError() != nil:
			u.events <- Refused{Correlation: e.CorrelationId, Err: base.RefusalOf(e.GetError())}
		}
	}
}

// finish ends the Session once: the end is surfaced and nothing follows it.
func (u *Unit) finish(end Ended) {
	u.endedOnce.Do(func() {
		u.mu.Lock()
		u.ended = true
		for _, flow := range u.active {
			flow.close()
		}
		u.active = map[string]*emitting{}
		u.mu.Unlock()
		u.events <- end
		close(u.events)
		close(u.done)
		u.cancel()
		u.conn.Close()
		u.listener.Close()
	})
}

// Close ends the Session in order: a CLOSE, the unit's own departure.
func (u *Unit) Close() error {
	u.mu.Lock()
	if u.ended {
		u.mu.Unlock()
		return nil
	}
	u.closing = true
	u.mu.Unlock()
	err := u.send(&pluginv1.Envelope{Payload: &pluginv1.Envelope_Session{Session: &pluginv1.SessionMessage{Kind: &pluginv1.SessionMessage_Close_{Close: &pluginv1.SessionMessage_Close{}}}}})
	u.stream.CloseSend()
	go func() {
		// The Core ends the stream on a CLOSE; if it does not, the departure still is one.
		select {
		case <-u.done:
		case <-time.After(2 * time.Second):
			u.finish(Ended{Closed: true})
		}
	}()
	return err
}

// Outcome is what became of a command.
type Outcome int

const (
	Accepted Outcome = iota + 1
	Done
	Failed
)

// Ack says what became of a command, correlated to it.
func (u *Unit) Ack(c Command, outcome Outcome, line string) error {
	return u.answer(c.ID, &pluginv1.Envelope{Payload: &pluginv1.Envelope_Ack{Ack: &pluginv1.Ack{Outcome: pluginv1.Ack_Outcome(outcome), Line: line}}})
}

// Answer answers a question, correlated to it.
func (u *Unit) Answer(q Question, payload []byte) error {
	return u.answer(q.ID, &pluginv1.Envelope{Payload: &pluginv1.Envelope_Query{Query: &pluginv1.Query{Kind: &pluginv1.Query_Answer_{Answer: &pluginv1.Query_Answer{Payload: payload}}}}})
}

// Severity is how routine or alarming an occurrence is, from 0 to 99: the author's statement and nobody
// else's. The zero value states nothing, and an occurrence reported with it is refused.
type Severity struct {
	value uint32
	set   bool
}

// SeverityOf is a severity the author states.
func SeverityOf(n uint8) Severity { return Severity{value: uint32(n), set: true} }

// Report reports an occurrence of a declared class, with the author's severity.
func (u *Unit) Report(occurrence string, severity Severity, line string, detail []byte) error {
	if !severity.set {
		return errors.New("an occurrence is reported with the author's severity, and none was stated")
	}
	if severity.value > 99 {
		return fmt.Errorf("a severity runs from 0 to 99, and %d is not one", severity.value)
	}
	return u.send(&pluginv1.Envelope{Payload: &pluginv1.Envelope_Event{Event: &pluginv1.Event{Occurrence: occurrence, Severity: severity.value, Line: line, Detail: detail}}})
}

// Health reports how well the unit is: a grade from 0 to 99, and a line. The library repeats the last
// report at every beat, and sends no beat before the first: a unit keeps its liveness only once its
// author has reported, so the first report must come within the tolerance the Core assigned.
func (u *Unit) Health(grade uint8, line string) error {
	if grade > 99 {
		return fmt.Errorf("a grade runs from 0 to 99, and %d is not one", grade)
	}
	u.reporting.Lock()
	defer u.reporting.Unlock()
	u.health = &pluginv1.Health{Grade: uint32(grade), Line: line}
	return u.send(&pluginv1.Envelope{Payload: &pluginv1.Envelope_Health{Health: &pluginv1.Health{Grade: uint32(grade), Line: line}}})
}

// Emit sends data on a stream, on the transport its activation named: one data envelope per packet on
// the ordered transport, one frame per datagram on the framed one, each after its length on either
// carried on a stream socket, numbered from 1 within the activation. Only the Core creates a stream's transport, so a stream it has not activated has nowhere to
// be written, and the library refuses rather than make one.
func (u *Unit) Emit(stream string, payload []byte) error {
	u.mu.Lock()
	flow := u.active[stream]
	u.mu.Unlock()
	if flow == nil {
		return &base.Refusal{Code: "stream.inactive", Message: fmt.Sprintf("the stream %s has not been activated", stream)}
	}
	flow.mu.Lock()
	defer flow.mu.Unlock()
	if flow.closed {
		return &base.Refusal{Code: "stream.inactive", Message: fmt.Sprintf("the stream %s has stopped", stream)}
	}
	flow.next++
	if flow.ring != nil {
		if err := flow.ring.Publish(uint64(time.Now().UnixNano()), payload); err != nil {
			flow.next--
			// Refused as an oversized datagram is on the framed transport: the transport took nothing.
			return &base.Refusal{Code: "stream.inactive", Message: fmt.Sprintf("the transport of %s took nothing: %v", stream, err)}
		}
		return nil
	}
	var message []byte
	if flow.framed {
		message = make([]byte, 16, 16+len(payload))
		binary.LittleEndian.PutUint64(message[0:8], flow.next)
		binary.LittleEndian.PutUint64(message[8:16], uint64(time.Now().UnixNano()))
		message = append(message, payload...)
	} else {
		e := u.envelopes.Seal(&pluginv1.Envelope{Payload: &pluginv1.Envelope_Data{Data: &pluginv1.Data{Sequence: flow.next, Payload: payload}}})
		var err error
		if message, err = proto.Marshal(e); err != nil {
			return err
		}
	}
	if flow.lengthed {
		// On a stream socket each message follows its length, and is written whole.
		prefixed := make([]byte, 4, 4+len(message))
		binary.LittleEndian.PutUint32(prefixed, uint32(len(message)))
		message = append(prefixed, message...)
	}
	if _, err := flow.conn.Write(message); err != nil {
		return &base.Refusal{Code: "stream.inactive", Message: fmt.Sprintf("the transport of %s took nothing: %v", stream, err)}
	}
	return nil
}

// Offered is a member of a family the unit offered: Stream is <family>.<key>, the name it is started and
// emitted on by.
type Offered struct {
	Stream, Family, Key string
	MaxFrame            int64
	Label               string
}

// Offer says what an offer may narrow: a largest frame no larger than the family's, and a label of its
// own. Zero values keep the family's.
type Offer struct {
	MaxFrame int64
	Label    string
}

const (
	keyWidth     = 16
	labelCeiling = 64
)

func keyOK(key string) bool {
	if len(key) == 0 || len(key) > keyWidth {
		return false
	}
	for _, c := range key {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

func labelOK(label string) bool {
	if len(label) > labelCeiling {
		return false
	}
	for i := 0; i < len(label); i++ {
		if label[i] < 0x20 || label[i] > 0x7e {
			return false
		}
	}
	return true
}

// Offer makes a member of one of the unit's families: <family>.<key>, which a client may then start, and
// which is emitted on as any stream once the Core activates it. It is checked here as the Core checks it,
// in the same order, and refused with the Core's code; the Core checks it again.
func (u *Unit) Offer(family, key string, o Offer) (Offered, error) {
	refused := func(code, format string, args ...any) (Offered, error) {
		return Offered{}, &base.Refusal{Code: code, Message: fmt.Sprintf(format, args...)}
	}
	u.mu.Lock()
	f, declared := u.families[family]
	count := 0
	for _, other := range u.offered {
		if other.Family == family {
			count++
		}
	}
	member := family + "." + key
	_, already := u.offered[member]
	u.mu.Unlock()
	instances, maxFrame := f.Instances, f.MaxFrame
	if instances == 0 {
		instances = 8
	}
	if maxFrame == 0 {
		maxFrame = 1 << 20
	}
	switch {
	case !declared:
		return refused("scope.undeclared", "the Plugin declares no family %s", family)
	case !slices.Contains(u.admission.Granted.Streams, family):
		return refused("scope.withheld", "the family %s is declared and not granted", family)
	case !keyOK(key):
		return refused("stream.member.key", "the key %q is not [a-z0-9-], 1 to %d bytes", key, keyWidth)
	case already:
		return refused("stream.member.offered", "the member %s is already offered", member)
	case count >= instances:
		return refused("stream.family.full", "the family %s already has its %d members", family, instances)
	case o.MaxFrame > maxFrame:
		return refused("stream.member.max_frame", "the member's largest frame, %d bytes, is above the family's %d", o.MaxFrame, maxFrame)
	case o.MaxFrame < 0:
		return refused("stream.member.max_frame", "the member's largest frame, %d bytes, is not a size", o.MaxFrame)
	case !labelOK(o.Label):
		return refused("stream.member.label", "the label %q is not printable ASCII of at most %d bytes", o.Label, labelCeiling)
	}
	offered := Offered{Stream: member, Family: family, Key: key, MaxFrame: maxFrame, Label: f.Label}
	if o.MaxFrame > 0 {
		offered.MaxFrame = o.MaxFrame
	}
	if o.Label != "" {
		offered.Label = o.Label
	}
	u.mu.Lock()
	u.offered[member] = offered
	u.mu.Unlock()
	err := u.send(&pluginv1.Envelope{Payload: &pluginv1.Envelope_Session{Session: &pluginv1.SessionMessage{Kind: &pluginv1.SessionMessage_StreamOffer_{
		StreamOffer: &pluginv1.SessionMessage_StreamOffer{Family: family, Key: key, MaxFrame: uint64(o.MaxFrame), Label: o.Label}}}}})
	if err != nil {
		u.mu.Lock()
		delete(u.offered, member)
		u.mu.Unlock()
		return Offered{}, err
	}
	return offered, nil
}

// Withdraw ends a member the unit offered: the name no longer exists, whatever flowed on it stops, and an
// emission on it is refused as on any stream not active.
func (u *Unit) Withdraw(family, key string) error {
	member := family + "." + key
	u.mu.Lock()
	_, offered := u.offered[member]
	delete(u.offered, member)
	if flow := u.active[member]; flow != nil {
		flow.close()
	}
	delete(u.active, member)
	u.mu.Unlock()
	if !offered {
		return &base.Refusal{Code: "stream.member.unknown", Message: fmt.Sprintf("the member %s is not offered", member)}
	}
	return u.send(&pluginv1.Envelope{Payload: &pluginv1.Envelope_Session{Session: &pluginv1.SessionMessage{Kind: &pluginv1.SessionMessage_StreamWithdraw_{
		StreamWithdraw: &pluginv1.SessionMessage_StreamWithdraw{Family: family, Key: key}}}}})
}

// Offers are the members the unit has offered and not withdrawn, in the order of their names.
func (u *Unit) Offers() []Offered {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make([]Offered, 0, len(u.offered))
	for _, o := range u.offered {
		out = append(out, o)
	}
	slices.SortFunc(out, func(a, b Offered) int { return strings.Compare(a.Stream, b.Stream) })
	return out
}

// emitting is one activated stream: the library's connection to its transport, and the next sequence.
// On the shared ring the connection is held for the stream's life and the frames go into the ring.
type emitting struct {
	conn   net.Conn
	framed bool
	// lengthed is a stream socket: each message is written after its length.
	lengthed bool
	ring     *ring.Writer
	mu       sync.Mutex
	next     uint64
	closed   bool
}

// close lets the transport go, and the ring's mapping with it, once nothing is being emitted on it.
func (e *emitting) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	e.conn.Close()
	if e.ring != nil {
		e.ring.Close()
		e.ring = nil
	}
}

// connect reaches the transport an activation names, as the Core created it.
func connect(a *pluginv1.Control_Activate) (*emitting, error) {
	switch a.Transport {
	case pluginv1.Control_Activate_TRANSPORT_ORDERED:
		conn, err := net.Dial("unixpacket", a.Address)
		if err != nil {
			return nil, fmt.Errorf("the transport of %s at %s cannot be reached: %w", a.Stream, a.Address, err)
		}
		return &emitting{conn: conn}, nil
	case pluginv1.Control_Activate_TRANSPORT_FRAMED:
		conn, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: a.Address, Net: "unixgram"})
		if err != nil {
			return nil, fmt.Errorf("the transport of %s at %s cannot be reached: %w", a.Stream, a.Address, err)
		}
		return &emitting{conn: conn, framed: true}, nil
	case pluginv1.Control_Activate_TRANSPORT_SHARED_OBJECT:
		return connectRing(a)
	case pluginv1.Control_Activate_TRANSPORT_ORDERED_STREAM, pluginv1.Control_Activate_TRANSPORT_FRAMED_STREAM:
		conn, err := net.Dial("unix", a.Address)
		if err != nil {
			return nil, fmt.Errorf("the transport of %s at %s cannot be reached: %w", a.Stream, a.Address, err)
		}
		return &emitting{conn: conn, framed: a.Transport == pluginv1.Control_Activate_TRANSPORT_FRAMED_STREAM, lengthed: true}, nil
	}
	return nil, fmt.Errorf("the transport %s of %s is not one this library reaches", a.Transport, a.Stream)
}

// connectRing reaches a stream's ring: it connects to the socket the activation names and takes the
// descriptor the Core hands the first connection, on one byte.
func connectRing(a *pluginv1.Control_Activate) (*emitting, error) {
	conn, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: a.Address, Net: "unixpacket"})
	if err != nil {
		return nil, fmt.Errorf("the ring of %s at %s cannot be reached: %w", a.Stream, a.Address, err)
	}
	fail := func(format string, args ...any) (*emitting, error) {
		conn.Close()
		return nil, fmt.Errorf("the ring of %s: "+format, append([]any{a.Stream}, args...)...)
	}
	buf, oob := make([]byte, 1), make([]byte, unix.CmsgSpace(4))
	_, oobn, _, _, err := conn.ReadMsgUnix(buf, oob)
	if err != nil {
		return fail("no descriptor was handed: %v", err)
	}
	messages, err := unix.ParseSocketControlMessage(oob[:oobn])
	if err != nil || len(messages) != 1 {
		return fail("no descriptor was handed")
	}
	fds, err := unix.ParseUnixRights(&messages[0])
	if err != nil || len(fds) != 1 {
		return fail("no descriptor was handed")
	}
	f := os.NewFile(uintptr(fds[0]), a.Stream)
	defer f.Close()
	w, err := ring.OpenWriter(f)
	if err != nil {
		return fail("%v", err)
	}
	return &emitting{conn: conn, ring: w}, nil
}

func ack(outcome pluginv1.Ack_Outcome, line string) *pluginv1.Envelope {
	return &pluginv1.Envelope{Payload: &pluginv1.Envelope_Ack{Ack: &pluginv1.Ack{Outcome: outcome, Line: line}}}
}

// Fail says what went wrong with a message the Core sent, correlated to it: a code and a message.
func (u *Unit) Fail(about, code, message string) error {
	return u.answer(about, &pluginv1.Envelope{Payload: &pluginv1.Envelope_Error{Error: &pluginv1.Error{Code: code, Message: message}}})
}

// Rewrite replaces the value of a secret the Plugin declares in Rewrites, at path — the value `${bind.<name>}`
// resolved to — without a restart: the new value is written beside it as `value.new`, flushed, and renamed
// over it, so a reader meets the old value or the new one and never a part of either. The Core never opens
// it; the unit reads it again when it next needs it.
func Rewrite(path string, value []byte) error {
	next := filepath.Join(filepath.Dir(path), "value.new")
	f, err := os.OpenFile(next, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(value); err != nil {
		f.Close()
		os.Remove(next)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(next)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(next)
		return err
	}
	if err := os.Rename(next, path); err != nil {
		os.Remove(next)
		return err
	}
	if dir, err := os.Open(filepath.Dir(path)); err == nil {
		dir.Sync()
		dir.Close()
	}
	return nil
}
