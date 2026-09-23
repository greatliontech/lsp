# The LSP binding

This module carries three packages: `jsonrpc2` (the JSON-RPC 2.0
connection and its framers), `protocol` (the typed Language Server
Protocol surface over it) and `uri` (the `DocumentUri` type). The
protocol's message and structure types are generated from the LSP
meta-model (`protocol/internal/genlsp/testdata/metaModel.json`); the
meta-model is their contract and this document does not restate it.

This document is the contract for what the binding adds beyond the
meta-model: how messages are framed, how request ids are allocated and
cancelled, in what order inbound messages are handled, how payloads map
`null`, absence and union types to Go values, and how a caller splits a
request into sending and awaiting. The newline-delimited framer, the
pipeline and synchronous clients and the serving helpers in `jsonrpc2`
are outside it; LSP peers never use them.

Every observable rule carries an `INV-*` id and its enforcement: the
tests that pin it, or a `Lands:` line for what a seam named in
[The seams](#the-seams) introduces. A rule marked **kept** is the
binding's behaviour today; a rule marked **seam** holds once its seam
exists, and where it replaces behaviour the binding has today, that
behaviour is stated beside it under *Today*. A rule marked **kept in
part** is kept except for the clauses its *Seam* paragraph replaces. A
clause no test pins says so, with `Lands: a test here with the seams`.

Tests are cited by name. A name alone is a test in this module. A name
prefixed *vig* is a test of the consumer `github.com/thegrumpylion/vig`
(`pkg/lsp`); such a citation binds once vig imports this module, and
until then vig's tests run the upstream `go.lsp.dev` copy this module
was forked from. Every rule cited only through vig gains a test in this
module with the seams.

Terms. The *read loop* is the goroutine that reads inbound frames and
dispatches them. A handler *releases* when it hands the read loop to a
successor before returning (`jsonrpc2.Async`). A frame is *written*
when the transport's `Write` has accepted all of its bytes; it says
nothing about the peer having read it. The *error observer* is the
connection's hook for failures it survives, exposed by the constructors
(INV-S).

## 1. Framing

INV-A, INV-B and INV-D are **kept**; INV-C and INV-E are **kept in
part**.

**INV-A.** Every outbound message is one frame: the header
`Content-Length: <n>\r\n\r\n` followed by exactly `n` body bytes. The
body is the encoded message; raw params and results pass into it
verbatim (INV-X). The header carries no other field. The frame is handed
to the transport in a single `Write`, and concurrent senders never
interleave bytes of two frames: frames are written one at a time, whole.
*Enforced by:* `TestStreamWriteSingleWrite`, `TestStreamConcurrentWrites`,
`TestStreamRoundTrip`; vig `TestRequestNotOvertakenByLaterDidChange`
parses every outbound frame of a live session from its header. No test
pins the absence of other header fields. *Lands:* a test here with the
seams.

**INV-B.** An inbound header block is a sequence of `Name: value` lines,
each ending in CRLF or a bare LF, terminated by an empty line. The name
`Content-Length` is matched case-insensitively; its value, trimmed of
spaces and tabs, is a decimal integer. Every other field, including
`Content-Type`, is read and ignored; the body is read as JSON. A header
or body split across any number of transport reads is reassembled.
*Enforced by:* `TestHeaderStreamUnknownHeadersIgnored`,
`TestHeaderStreamPartialReads`.

**INV-C.** A header block that lacks the `Content-Length` field, holds a
line without a colon, or declares a length that is zero, negative,
non-numeric or above 2^30 bytes (1 GiB) is `ErrInvalidHeader`.
*Enforced by:* `TestHeaderStreamContentLengthErrors` for the length
cases. Its line-without-a-colon case also lacks a `Content-Length`
field, so it passes without the colon rule. *Lands:* a test here with
the seams.

*Seam.* A header line longer than 8 KiB (8192 bytes, including its line
end) is `ErrInvalidHeader`, reached without buffering more than the
bound: a peer cannot grow the reader's memory with a header that never
ends. 8 KiB holds any `Content-Length` or `Content-Type` line with room
to spare. *Today:* header lines are unbounded; a line without a line end
is buffered until the transport ends. *Lands:* when the robustness seam
is cut.

**INV-D.** The transport ending before the first byte of a header is a
clean end of the connection (`Err` reports nil). Ending inside a header
block or before the declared body length is `io.ErrUnexpectedEOF`.
*Enforced by:* `TestStreamReadEOF`, `TestStreamReadUnexpectedEOF`,
`TestGracefulClose`.

**INV-E.** A framing error (INV-C, INV-D) ends the connection (INV-L):
the frame boundary is lost and no resynchronisation is possible. An
inbound JSON array is a JSON-RPC batch: its members are dispatched in
array order under the rules of section 3, malformed members are answered
with a null-id error, the answers return as one array frame, and an
empty array is answered with one null-id `InvalidRequest` error; the
connection stays open. *Enforced by:* `TestStreamReadUnexpectedEOF`,
`TestDirectBatch`, `TestBatchMixedCallsAndNotifications`,
`TestBatchMalformedElement`, `TestBatchEmptyArray`. No test pins that a
framing error drains pending calls, or the array order of batch
dispatch. *Lands:* a test here with the seams.

*Seam.* A well-framed body that is not one JSON-RPC 2.0 message is
answered with a null-id error response and the connection goes on with
the next frame: `ParseError` (-32700) for a body that is not JSON (or
has trailing content), `InvalidRequest` (-32600) for a JSON value that
is not a request, a notification or a reply (not an object, a missing or
wrong `jsonrpc` member, `method` beside `result` or `error`). Such a
body resolves no pending call, even when it names an id. A reply that is
a batch member resolves its call as a single reply would. *Today:* a
malformed single body ends the connection like a framing error, and
calls awaiting a reply return `ParseError` or `InvalidRequest`, pinned
by `TestConnCallFallbackRejectsMalformedCanonicalResponse`; a reply
inside a batch is answered `InvalidRequest` and resolves no call.
*Lands:* when the robustness seam is cut.

## 2. Ids and cancellation

INV-F, INV-G and INV-J are **kept**; INV-H, INV-I, INV-K and INV-L are
**kept in part**; INV-N is **seam**.

**INV-F.** Request ids this end allocates are JSON numbers, unique per
connection, counting up from 1. An id is allocated after the params
encode and before the frame is written; a call whose params fail to
encode allocates none and writes nothing. Calls made one after another
from one goroutine carry increasing ids in wire order; calls made
concurrently are written in the order they reach the transport, which
need not be id order. *Enforced by:* `TestCallMarshalErrorZeroID`;
`TestCancelPropagatesToHandler` relies on the first call carrying id 1.
No test pins wire-order monotonicity. *Lands:* a test here with the
seams.

**INV-G.** The counter, the table of calls awaiting a reply and the
table of inbound calls being handled belong to one connection. A new
connection over a new transport (a restarted server) starts again at
id 1, and nothing from the previous connection (a pending call, a late
reply, a cancel registration) can reach it. *Enforced by:* construction;
each connection owns its state and no API moves it between connections.

**INV-H.** Inbound request ids are numbers or strings and are answered
verbatim. A reply whose id names no call awaiting a reply is dropped. A
late reply to a call its caller already abandoned never resolves a later
call. *Enforced by:* `TestID_RoundTrip`,
`TestCanceledCallLateResponseDoesNotReachLaterCall`,
`TestOutgoingCallSlotsUnmatchedIDs`.

*Seam.* The peer may reuse an inbound id as soon as its answer is
written, and a request arriving under the reused id is registered, and
cancellable (INV-J), for its whole run. *Today:* the id is released
before the answer is written and released again when the handler's
bookkeeping ends; a request reusing the id in between loses its
registration to the second release, and a `$/cancelRequest` for it is
then a no-op. *Lands:* when the robustness seam is cut.

**INV-I.** Cancelling a call whose frame is written and whose reply has
not arrived returns the call at once with the caller's cancellation
(`context.Canceled` or `context.DeadlineExceeded`), without waiting for
the peer, and writes a `$/cancelRequest` carrying the call's id, as its
own frame after the call's. *Enforced by:*
`TestClientContextCancelStopsWaiting` for the prompt return. The
notification is observed only through vig
`TestCompletionSupersedesInFlight`, which sees the server-side handler
cancelled. *Lands:* a test here with the seams.

*Seam.* `$/cancelRequest` is written at most once per call, and only for
a call whose frame was written and whose reply has not arrived: a call
whose frame was never written (INV-AI) or whose reply arrived first
writes no cancel. *Today:* a cancelled call writes the notification
whenever its context is done when the call returns, including for a
frame never written and for a reply that won the race. *Lands:* when
the split call is cut.

**INV-J.** An inbound `$/cancelRequest` is observed on the read loop, in
wire order. It cancels the handler context of the inbound call its id
names while that call's handler runs; naming any other id, a finished
call, or a call answered on the read loop without release, does
nothing. The cancel observer registers a call before the call's handler
is released, so a cancel read after its call always finds it.
*Enforced by:* `TestCancelHandlerCancelsInFlightRequests`,
`TestCancelHandlerCancellerUnknownID`; vig
`TestServerCancelReachesHostRunRequest`. No test here pins
registration before release. *Lands:* a test here with the seams.

**INV-K.** A cancelled inbound call is answered with what its handler
returns. A call whose context is already cancelled when typed dispatch
reaches it is answered `RequestCancelled` (-32800) without running the
method. A handler error that is a `jsonrpc2.Error` keeps its code; any
other error is sent with its message and the code of the first
`jsonrpc2.Error` it wraps, else code 0. *Enforced by:*
`TestClientHandlerCanceledContextShortCircuits`, `TestToWireError`.

*Seam.* A handler whose context was cancelled by `$/cancelRequest` and
which returns that context's error (`context.Canceled`, possibly
wrapped) is answered `RequestCancelled` (-32800). *Today:* the answer
carries code 0 and the message `context canceled`; a consumer handler
that returns its context's error after a cancel (vig's `ApplyEdit` and
`ShowMessageRequest` do) sends an error code JSON-RPC does not define.
*Lands:* when the robustness seam is cut.

**INV-L.** The connection ends on a framing error (INV-E), on the
transport failing, on id exhaustion (INV-N), or on `Close`. When the
read side ends, every call awaiting a reply returns the error that
ended it. `Close` stops new work: sends after it begins return
`ErrClientClosing`. It then waits for calls awaiting a reply and
running handlers to finish, and closes the transport. *Enforced by:*
`TestGracefulClose` (the clean shutdown), `TestCloseDrainsInFlight`
(the wait for a running handler). No test pins that answers are not
written once `Close` begins, the read-side drain, or the wait for a
call awaiting a reply. *Lands:* a test here with the seams.

*Seam.* A transport failure on either side ends the connection: every
call awaiting a reply returns the error, every running handler's context
is cancelled, and `Close` returns once the released handlers return,
which is bounded by their honouring that context. Closing the transport
before `Close` ends the connection the same way. `Close` itself does the
same: it cancels every running handler's context and ends every call
awaiting a reply with `ErrClientClosing` instead of waiting for replies.
`Close` is the caller ending the connection, and waiting on a wedged
peer serves nothing, so `Close` is bounded by handlers honouring their
context alone. A call sent and not awaited (section 5) ends with the
connection's error and does not hold `Close`. *Today:* a failed `Write`
records the error and cancels running handlers, but calls awaiting a
reply keep waiting until the read side ends; `Close` waits for every
call awaiting a reply and for every running handler, and after the
transport is closed it still waits for released handlers whose contexts
are not cancelled. *Lands:* when the robustness seam is cut.

**INV-N.** Every id this end allocates, and every id it writes in a
`$/cancelRequest`, lies in the LSP `integer` range (up to 2^31 - 1); the
id in the cancel equals the id the call was sent under. A connection
whose next id would pass 2^31 - 1 ends with an error instead of
allocating it (INV-L). *Today:* the counter is 64-bit and the cancel
narrows it to 32 bits. *Lands:* when the split call is cut.

## 3. The handler chain

INV-O, INV-P, INV-Q, INV-R and INV-U are **kept**; INV-S and INV-T are
**kept in part**; INV-V is **seam**.

**INV-O.** Inbound frames are read one at a time. A handler that does
not release runs to completion on the read loop before the next frame is
read, so messages handled this way (requests, notifications, and replies
to this end's calls, which are delivered by the same loop) are handled in
wire order: a notification never overtakes the one before it, an
unregistration never its registration. While an unreleased handler runs,
no reply to this end's calls is delivered. *Enforced by:* vig
`TestInboundNotificationsHandledInOrder`,
`TestRegisterThenUnregisterAppliedInOrder`. *Lands:* a test here with
the seams.

**INV-P.** A handler that releases lets the read loop go on to the next
frame at once and continues concurrently; handlers still start in wire
order. A released handler's request (method, params) and context stay
valid until it returns; an unreleased handler's are valid only until it
returns and must be copied to be retained. *Enforced by:*
`TestAsyncRunsConcurrently`, `TestDirectAsyncClonesRequest`,
`TestAsyncDoubleCallPanics`; vig `TestHostBlockingRequestsReleaseTheReadLoop`,
`TestConfigurationProviderReleasesTheReadLoop`.

**INV-Q.** A call's answer is the handler's return value, written by the
goroutine that ran the handler as it returns. A handler that computes
its answer on the read loop and releases just before returning has the
answer written off the loop: a transport write stalled behind another
sender then holds up no later inbound message. An unreleased handler's
writes (answer, notification, call frame) can block the read loop on the
transport. *Enforced by:* vig `TestInlineAnswersNeverBlockTheReadLoop`.
*Lands:* a test here with the seams.

**INV-R.** From inside a handler, sending a notification needs no
release. Awaiting the reply to a call on the same connection requires
releasing first, since no reply is delivered while an unreleased handler
runs (INV-O); an unreleased handler that awaits one deadlocks the
connection. Sending a call without awaiting it is INV-AH. *Enforced by:*
`TestServerInitiatedNotificationFromHandlerWithoutAsync`,
`TestBidirectionalServerInitiatedCall`.

**INV-S.** A handler that panics has its call answered `InternalError`
and then ends the connection: a panic is this end's programming error,
not the peer's. A notification handler that returns an error ends the
connection. Typed dispatch answers a call whose params do not decode
with `ParseError` (-32700). *Enforced by:* `TestHandlerPanicDoesNotLeak`,
`TestDirectHandlerPanicAnswersCall`, `TestClientDispatchMalformedParams`.

*Seam.* A notification whose params do not decode is dropped, and the
connection goes on with the next frame; this includes a
`$/cancelRequest` whose id is neither a number nor a string. The failure
is reported to the connection's error observer, which the constructors
expose; with no observer installed it is discarded. One message from the
peer must not end the session: a newer server sending a union arm the
3.18 meta-model lacks inside `textDocument/publishDiagnostics` would
otherwise take the whole connection down, and a client that restarts
crashed servers would restart it into the same failure. *Today:* such a
notification ends the connection, pinned by
`TestCancelHandlerMalformedCancelIDNotificationFailsConnection`.
*Lands:* when the robustness seam is cut.

**INV-T.** On both ends, a call for a method the chain does not handle
is answered `MethodNotFound`, and a notification for one is dropped.
*Enforced by:* `TestMethodNotFoundHandler`,
`TestClientHandlerUnknownMethodFallsBack` (the client end). *Today:* the
server end routes every method outside the meta-model to its `Server`'s
catch-all and never reaches its fallback; an unhandled notification's
error there ends the connection (INV-S). *Lands:* the server end, when
the robustness seam is cut.

**INV-U.** The chain the client and server constructors
install observes `$/cancelRequest` on the read loop and releases every
other message as it arrives: handlers run concurrently and carry no
mutual order. *Enforced by:* `TestCancelHandlerCancelsInFlightRequests`
(which runs that chain).

**INV-V.** The client and server constructors accept the inbound handler
chain the connection dispatches through; given none, they install the
chain of INV-U. The parts the constructors compose (typed dispatch to a
`Client` or `Server`, cancel observation, release) are public and
compose into any chain, including one that handles notifications and
state-answered requests on the read loop in wire order, releases the
requests whose handlers wait on outside work before running them, and
routes `$/cancelRequest` to the observer those requests are registered
with. The handler context carries the dispatcher for the peer. *Today:*
the chain is fixed, and the client constructor's handler context carries
the local `Client` rather than a dispatcher for the peer. *Lands:* when
the handler-chain constructor is cut.

## 4. Payload codec

INV-X, INV-Y, INV-Z, INV-AA and INV-AB are **kept**; INV-AC is **kept in
part**; INV-AD is **seam**. The rules are stated on the wire; the Go
shape each generated field takes (`Optional`, `Nullable`, pointer,
value, sealed interface) follows from them.

**INV-X.** Raw JSON (`jsonrpc2.RawMessage`, `LSPAny`) passes through
encoding verbatim; a nil raw value encodes as `null`, including as an
array element. Decoding into a raw value copies the bytes, never
aliasing the frame. Nil params, and raw params that are empty or
`null`, are written with the `params` member omitted. Params and
results are encoded and decoded with the union-aware codec on both ends
of every connection the constructors build. *Enforced by:*
`TestLSPCodecRawMessagePassthrough`, `TestLSPCodecRawMessageLifetime`,
`TestLSPAnyRoundTrip`, `TestMarshalParams` (nil params omitted); vig
`TestWireCodecRawMessages`.

**INV-Y.** An optional property that the meta-model does not make
nullable decodes `null` and absence alike as absent, and a present zero
(`""`, `0`, `false`) as present. It encodes absent as an omitted member
and a present zero as that zero. *Enforced by:* `TestOptionalJSON`,
`TestCompletionItemOptionalFieldsPreservePresentZeroOnWire`,
`TestEnumPointerPolicy`.

**INV-Z.** An optional property whose type includes `null` keeps three
states in both directions: absent (member omitted), `null`, and a value.
*Enforced by:* `TestNullableTriState`, `TestOptionalNullableStreamingDispatch`.

**INV-AA.** A required property missing from the input decodes to its
zero value without error. On encode, a required property is always
written: an unset nullable one as `null`, an unset array as `[]`.
No test pins it. *Lands:* a test here with the seams.

**INV-AB.** A union decodes `null` to no value, for every union, whether
or not the meta-model lists a `null` arm. Otherwise the JSON kind of the
value (string, number, boolean, array, object) selects among the arms;
among object arms a string `kind` member naming an arm's literal selects
that arm, and otherwise the first arm to decode wins, trying in turn the
arms whose required members are present and whose known members cover
every member of the object (widest first, so a superset arm wins over
its subset), then the arms whose required members are present, then any
arm, ignoring unknown members. A value no arm accepts fails the
enclosing message (INV-S). On encode, a union with no value is omitted
when the property is optional and written `null` when required; an arm
holding a nil pointer is written `null`. *Enforced by:*
`TestUnionCoverageSweep`, `FuzzUnionDispatchOracle`,
`TestCommandOrCodeActionDispatch`, `TestDuplicateKindDiscriminatorUsesLastValue`,
`TestTupleAndScalarUnion`. No test pins the encode half. *Lands:* a test
here with the seams.

**INV-AC.** Decoding is lenient where the wire is sloppy and strict where
values would change: unknown members are ignored; a repeated member takes
its last value; invalid UTF-8 inside a string becomes U+FFFD while an
invalid escape is an error; an integer-typed value with a fraction, an
exponent, or outside its range is an error. *Enforced by:*
`TestForwardCompatIgnoresUnknownFields`, `TestWireDuplicateKeysLastWins`,
`TestWireInvalidUTF8Mangled`, `TestDVNumbers`.

A `DocumentUri` or `URI` value decodes into the canonical form of the
`uri` package, so equal URIs spelled differently on the wire compare
equal once decoded. The canonical form of
`scheme:[//authority]path[?query][#fragment]` is built as follows.

- **Scheme.** A string with no scheme is a `file` URI.
- **Authority.** Written after `//` when present; a `file` URI always
  carries the `//`, so `file:///p` stays `file:///p`. The user-info is
  percent-normalised like the path; the host is lower-cased; a `:port`
  is kept.
- **Path.** For `file`, `http` and `https`, a path not starting with
  `/` gains one (`file:a.go` is `file:///a.go`). A Windows drive letter
  opening the path (`/C:` or `C:`) is lower-cased, and its colon is
  percent-encoded with the rest: `file:///C:/x` is `file:///c%3A/x`.
- **Percent-encoding.** Every well-formed `%XX` run that decodes to valid
  UTF-8 is decoded; the component is then re-encoded so that exactly the
  unreserved bytes (`A`-`Z`, `a`-`z`, `0`-`9`, `-`, `.`, `_`, `~`) stay
  literal, plus `/` in the path and `:`, `[`, `]` in the host, and every
  other byte becomes `%XX` in upper-case hex. A `%` that does not open a
  decodable run is itself encoded (`%zz` becomes `%25zz`).
- **Query and fragment.** Percent-normalised like the path without the
  `/` exception; an empty `?` or `#` is dropped.

*Enforced by:* `TestGeneratedURIFieldsParseWithExternalURI`,
`TestCanonicalEquivalentURIsCompareEqual`, `TestVectors`,
`TestPercentDecodeVscodeGracefulRules`.

*Seam.* The scheme is lower-cased (RFC 3986 case normalisation), so
`FILE:///A` is `file:///A`. This departs from vscode-uri, which keeps
the scheme's case; the `uri` package's documentation states the
difference. A string the package cannot canonicalise (a scheme holding a
byte outside `A`-`Z`, `a`-`z`, `0`-`9`, `+`, `-`, `.`, `_`, or no
authority and a path starting with `//`) is kept verbatim, and the
message decodes. *Today:* the scheme keeps its case as vscode-uri does,
so `FILE` is not the `file` scheme and `FILE:///A` loses its empty
authority to become `FILE:/A`; an unparseable string fails the message
(INV-S). *Lands:* when the robustness seam is cut.

**INV-AD.** The codec of INV-X is a public value, installable on any
connection a caller builds, so a connection built outside the
constructors encodes and decodes exactly as theirs do. *Lands:* when the
codec export is cut.

## 5. The split call

INV-AE through INV-AH are **seam**; INV-AI is **kept in part**.

A call is two steps: *send*, which returns once the call's frame is
written and reports the call's id, and *await*, which returns the
outcome. The one-step call is send followed by await and obeys the same
rules. Every request the typed dispatchers make can be made in two
steps, with the reply decoded by the codec of INV-X.

**INV-AE.** Send returns only after the call's frame is written, with
the id it was sent under. Any send begun after it returns (a request, a
notification, or an answer, from any goroutine that observes the return)
is written after that frame; sends concurrent with it are unordered
relative to it. Send's context governs the send alone. A send refused
before its frame reaches the transport (INV-AI, or the connection
closing) reports that error, writes nothing and leaves nothing to await.
A `Write` that fails ends the connection (INV-L), and send reports the
failure. *Lands:* when the split call is cut.

**INV-AF.** The pending call is registered before its frame is written,
so a reply that arrives before the caller awaits is kept. Await returns
exactly one outcome: the reply, the peer's error response, the
cancellation (INV-AG), or the error that ended the connection (INV-L).
Await takes its own context, which bounds the wait: a done await context
cancels the call as INV-AG does. *Lands:* when the split call is cut.

**INV-AG.** A sent call may be cancelled without being awaited. If its
reply has not arrived, cancelling writes the `$/cancelRequest` of INV-I,
drops the pending call so that a later reply is discarded (INV-H), and
makes await return the cancellation. If its reply arrived first,
cancelling writes nothing and await returns the reply. A sent call that
is neither awaited nor cancelled holds its reply until the connection
ends, when it ends with the connection's error (INV-L); it never holds
`Close`. *Lands:* when the split call is cut.

**INV-AH.** Send never waits for a reply. A handler that has not
released may therefore send a call without awaiting it; the reply is
delivered once the handler returns or releases (INV-O). A caller that
owns wire order can hold its next send until the previous call's frame
is written and await the reply elsewhere. *Lands:* when the split call
is cut.

**INV-AI.** A send (a call, a notification, or an answer) whose context
is done before its frame reaches the transport, including while it
waits behind another sender, writes nothing and returns the context's
error. A notification's send returns only after its frame is written or
refused. *Enforced by:* `TestFrameWriteCallHonorsContextCanceledWhileQueued`
(calls), `TestStreamContextCanceled`; vig
`TestRequestsLaunchBehindDidChange`. No test pins the notification's
check while it waits behind another sender. *Lands:* a test here with
the seams.

*Seam.* A call refused this way also writes no `$/cancelRequest`
(INV-I): nothing about it reaches the wire. *Today:* a call refused this
way still writes a `$/cancelRequest` for its id. *Lands:* when the split
call is cut.

## The seams

Four changes the binding will hold once they are cut, each stated by the
rules it makes hold.

- **The codec export.** The union-aware payload codec becomes a public
  value (INV-AD), so a caller building its own connection no longer
  copies it.
- **The handler-chain constructor.** The client and server constructors
  take the inbound handler chain, defaulting to today's, and their
  handler context carries the dispatcher for the peer (INV-V), so a
  caller that needs wire-ordered handling no longer assembles the
  connection itself.
- **The split call.** A call splits into send, returning once its frame
  is written with its id, and await, returning its outcome under its own
  context; a sent call can be cancelled unawaited (INV-AE through
  INV-AH). `$/cancelRequest` is written only for a written, unanswered
  call (INV-I, INV-AI), with an id in the LSP integer range (INV-N). A
  caller no longer infers "frame written" from the transport's bytes.
- **The robustness seam.** No single message from the peer ends the
  session unless its framing is lost, and a failing transport ends it
  cleanly on either side:
  - header lines are bounded (INV-C);
  - a well-framed malformed body is answered and skipped, and a reply
    inside a batch resolves its call (INV-E);
  - a notification whose params do not decode is dropped and reported to
    the error observer (INV-S);
  - both ends answer an unhandled call `MethodNotFound` and drop an
    unhandled notification (INV-T);
  - a handler returning its cancelled context's error answers
    `RequestCancelled` (INV-K);
  - a reused inbound id keeps its registration (INV-H);
  - URIs decode to one canonical form with a lower-cased scheme and a
    verbatim fallback (INV-AC).

  A transport failure on either side, a transport closed before
  `Close`, or `Close` itself ends every pending call and cancels every
  running handler (INV-L). A caller no longer needs to kill the server
  process before `Close` to be sure `Close` returns.
