# ofxPocoWebSockets

A text WebSocket client for openFrameworks projects that already use ofxPoco.
It is intended for local tools, device control, and protocols such as Chrome
DevTools. It supports plain `ws://` connections and UTF-8 text messages.

Add `ofxPoco` and `ofxPocoWebSockets` with the Project Generator. In this
checkout, select `ExternalAddons/ofxPocoWebSockets` as a local addon.

```cpp
#include "ofxPocoWebSockets.h"

ofxPocoWebSockets socket;
bool sent = false;

void ofApp::setup() {
    socket.connect("127.0.0.1", 9000, "/echo");
}

void ofApp::update() {
    if (!sent && socket.state() == ofxPocoWebSockets::State::Open) {
        sent = socket.sendText("Hello");
    }
    while (auto message = socket.receiveText()) {
        ofLogNotice() << *message;
    }
}

void ofApp::exit() {
    socket.close();
}
```

`connect()` starts the handshake on a worker thread. Call `state()` to
check the result and `error()` for the latest failure. Call `connect()`
and `close()` from the same owning thread. `sendText()` queues a message
and returns false if the connection is unavailable or the send queue is
full. `receiveText()` returns the next complete message, or an empty
optional when no message is ready. Received messages remain available
after a peer closes the connection, until you call `close()` or reconnect.

Each queue holds up to 256 messages and 64 MiB of text. Incoming message
fragments count toward the same per-message size limit. Exceeding a receive
limit ends the connection with `State::Failed`.

## Local echo example

The [example](example/src/main.cpp) starts a loopback server on an ephemeral
port, sends a greeting, prints the echoed text, and exits. It runs in the
console and requires neither Chrome nor a public service. Generate the addon
examples with `Scripts/createAddonExamples.sh`, then build and run
`AddonsExamples/ofxPocoWebSockets_example` from Xcode or with Make.
