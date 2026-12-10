#include "ofMain.h"
#include "ofxPocoWebSockets.h"

#include "Poco/Buffer.h"
#include "Poco/Net/HTTPRequestHandler.h"
#include "Poco/Net/HTTPRequestHandlerFactory.h"
#include "Poco/Net/HTTPServer.h"
#include "Poco/Net/HTTPServerRequest.h"
#include "Poco/Net/HTTPServerResponse.h"
#include "Poco/Net/SocketAddress.h"
#include "Poco/Net/WebSocket.h"

#include <chrono>

namespace {
	using namespace Poco::Net;

	// A local server keeps the example independent of any public echo service.
	class EchoHandler : public HTTPRequestHandler {
	public:
		void handleRequest(HTTPServerRequest& request, HTTPServerResponse& response) override {
			try {
				WebSocket socket(request, response);
				socket.setReceiveTimeout(Poco::Timespan(3, 0));
				socket.setMaxPayloadSize(1024);
				Poco::Buffer<char> frame(0);
				int flags = 0;
				const int size = socket.receiveFrame(frame, flags);
				if(flags == WebSocket::FRAME_TEXT) {
					socket.sendFrame(frame.begin(), size, WebSocket::FRAME_TEXT);
					socket.shutdown();
					frame.resize(0);
					socket.receiveFrame(frame, flags);
				}
			} catch(const Poco::Exception& error) {
				ofLogWarning("echo server") << error.displayText();
			}
		}
	};

	class EchoFactory : public HTTPRequestHandlerFactory {
	public:
		HTTPRequestHandler* createRequestHandler(const HTTPServerRequest&) override {
			return new EchoHandler;
		}
	};
}

int main() {
	using State = ofxPocoWebSockets::State;
	try {
		Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
		Poco::Net::HTTPServer server(new EchoFactory, listener, new Poco::Net::HTTPServerParams);
		server.start();

		ofxPocoWebSockets client;
		if(!client.connect("127.0.0.1", listener.address().port(), "/echo")) {
			ofLogError("echo client") << client.error();
			return 1;
		}

		const std::string greeting = "Hello from openFrameworks";
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		bool sent = false;
		while(std::chrono::steady_clock::now() < deadline) {
			const auto state = client.state();
			if(!sent && state == State::Open) {
				sent = client.sendText(greeting);
			}
			if(auto message = client.receiveText()) {
				ofLogNotice("echo client") << "Received: " << *message;
				client.close();
				return *message == greeting ? 0 : 1;
			}
			if(state == State::Failed || state == State::Closed) {
				ofLogError("echo client") << "Connection ended before the echo. " << client.error();
				return 1;
			}
			ofSleepMillis(10);
		}
		ofLogError("echo client") << "Timed out waiting for an echo";
		return 1;
	} catch(const Poco::Exception& error) {
		ofLogError("echo example") << error.displayText();
		return 1;
	}
}
