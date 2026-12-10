#include "ofxPocoWebSockets.h"

#include "Poco/Buffer.h"
#include "Poco/Exception.h"
#include "Poco/Net/HTTPClientSession.h"
#include "Poco/Net/HTTPRequest.h"
#include "Poco/Net/HTTPResponse.h"
#include "Poco/Net/WebSocket.h"

#include <stdexcept>
#include <utility>

namespace {
	constexpr int maxMessageBytes = 64 * 1024 * 1024;
	constexpr std::size_t maxQueuedMessages = 256;
}

ofxPocoWebSockets::~ofxPocoWebSockets() {
	close();
}

bool ofxPocoWebSockets::connect(const std::string& host, unsigned short port, const std::string& path) {
	close();
	{
		std::lock_guard<std::mutex> lock(mutex);
		lastError.clear();
		connectionState = State::Connecting;
	}
	if(host.empty() || host.find_first_of("\r\n") != std::string::npos || port == 0 ||
	   path.empty() || path.front() != '/' || path.find_first_of("\r\n") != std::string::npos) {
		fail("Expected a host, a nonzero port, and a request path beginning with /");
		return false;
	}

	stopRequested = false;
	try {
		worker = std::thread(&ofxPocoWebSockets::run, this, host, port, path);
	} catch(const std::exception& exception) {
		fail(exception.what());
		return false;
	}
	return true;
}

void ofxPocoWebSockets::close() {
	stopRequested = true;
	if(worker.joinable()) {
		worker.join();
	}
	std::lock_guard<std::mutex> lock(mutex);
	connectionState = State::Closed;
	outgoing.clear();
	incoming.clear();
	outgoingBytes = 0;
	incomingBytes = 0;
}

bool ofxPocoWebSockets::sendText(std::string message) {
	std::lock_guard<std::mutex> lock(mutex);
	if(stopRequested || connectionState != State::Open || outgoing.size() >= maxQueuedMessages ||
	   message.size() > maxMessageBytes - outgoingBytes) {
		return false;
	}
	const auto size = message.size();
	outgoing.push_back(std::move(message));
	outgoingBytes += size;
	return true;
}

std::optional<std::string> ofxPocoWebSockets::receiveText() {
	std::lock_guard<std::mutex> lock(mutex);
	if(incoming.empty()) {
		return std::nullopt;
	}
	std::string message = std::move(incoming.front());
	incomingBytes -= message.size();
	incoming.pop_front();
	return message;
}

ofxPocoWebSockets::State ofxPocoWebSockets::state() const {
	std::lock_guard<std::mutex> lock(mutex);
	return connectionState;
}

std::string ofxPocoWebSockets::error() const {
	std::lock_guard<std::mutex> lock(mutex);
	return lastError;
}

void ofxPocoWebSockets::fail(std::string error) {
	std::lock_guard<std::mutex> lock(mutex);
	lastError = std::move(error);
	connectionState = State::Failed;
}

void ofxPocoWebSockets::run(const std::string& host, unsigned short port, const std::string& path) {
	using namespace Poco::Net;
	const Poco::Timespan socketTimeout(2, 0);

	try {
		HTTPClientSession session(host, port);
		session.setTimeout(socketTimeout);
		HTTPRequest request(HTTPRequest::HTTP_GET, path, HTTPMessage::HTTP_1_1);
		HTTPResponse response;
		WebSocket socket(session, request, response);
		socket.setMaxPayloadSize(maxMessageBytes);
		socket.setReceiveTimeout(socketTimeout);
		socket.setSendTimeout(socketTimeout);
		{
			std::lock_guard<std::mutex> lock(mutex);
			connectionState = State::Open;
		}

		Poco::Buffer<char> frame(0);
		std::string message;
		bool receivingText = false;
		std::vector<std::string> commands;
		while(!stopRequested) {
			// Only the worker touches Poco's socket. Producers and consumers use the queues.
			{
				std::lock_guard<std::mutex> lock(mutex);
				commands.swap(outgoing);
				outgoingBytes = 0;
			}
			for(const auto& command : commands) {
				if(stopRequested) {
					break;
				}
				const auto size = static_cast<int>(command.size());
				if(socket.sendFrame(command.data(), size) != size) {
					throw std::runtime_error("Incomplete WebSocket frame write");
				}
			}
			commands.clear();
			if(!socket.available() && !socket.poll(Poco::Timespan(0, 10000), Socket::SELECT_READ)) {
				continue;
			}

			frame.resize(0);
			int flags = 0;
			const int size = socket.receiveFrame(frame, flags);
			const int opcode = flags & WebSocket::FRAME_OP_BITMASK;
			if(size == 0 && flags == 0) {
				break;
			}
			if(opcode == WebSocket::FRAME_OP_CLOSE) {
				socket.sendFrame(frame.begin(), size, WebSocket::FRAME_FLAG_FIN | WebSocket::FRAME_OP_CLOSE);
				std::lock_guard<std::mutex> lock(mutex);
				connectionState = State::Closed;
				return;
			}
			if(opcode == WebSocket::FRAME_OP_PING) {
				socket.sendFrame(frame.begin(), size, WebSocket::FRAME_FLAG_FIN | WebSocket::FRAME_OP_PONG);
				continue;
			}
			if(opcode == WebSocket::FRAME_OP_PONG) {
				continue;
			}
			if(opcode == WebSocket::FRAME_OP_BINARY) {
				socket.shutdown(WebSocket::WS_PAYLOAD_NOT_ACCEPTABLE);
				throw std::runtime_error("This WebSocket client accepts text messages only");
			}
			if(opcode == WebSocket::FRAME_OP_TEXT && !receivingText) {
				message.clear();
				receivingText = true;
			} else if(opcode != WebSocket::FRAME_OP_CONT || !receivingText) {
				socket.shutdown(WebSocket::WS_PROTOCOL_ERROR);
				throw std::runtime_error("Unexpected WebSocket frame");
			}
			if(static_cast<std::size_t>(size) > maxMessageBytes - message.size()) {
				socket.shutdown(WebSocket::WS_PAYLOAD_TOO_BIG);
				throw std::runtime_error("WebSocket message exceeds 64 MiB");
			}
			if(size > 0) {
				message.append(frame.begin(), size);
			}
			if(flags & WebSocket::FRAME_FLAG_FIN) {
				std::lock_guard<std::mutex> lock(mutex);
				if(incoming.size() >= maxQueuedMessages || message.size() > maxMessageBytes - incomingBytes) {
					throw std::runtime_error("WebSocket receive queue is full");
				}
				const auto messageSize = message.size();
				incoming.push_back(std::move(message));
				incomingBytes += messageSize;
				receivingText = false;
			}
		}
		if(stopRequested) {
			socket.shutdown();
		} else {
			fail("WebSocket connection ended without a close frame");
			return;
		}
	} catch(const Poco::Exception& exception) {
		if(!stopRequested) {
			fail(exception.displayText());
			return;
		}
	} catch(const std::exception& exception) {
		if(!stopRequested) {
			fail(exception.what());
			return;
		}
	}

	std::lock_guard<std::mutex> lock(mutex);
	connectionState = State::Closed;
}
