#pragma once

#include <atomic>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

class ofxPocoWebSockets {
public:
	enum class State { Idle, Connecting, Open, Closed, Failed };

	ofxPocoWebSockets() = default;
	~ofxPocoWebSockets();

	// Call connect() and close() from the same owning thread.
	bool connect(const std::string& host, unsigned short port, const std::string& path = "/");
	void close();

	// Queue a text message. Returns false if the connection is unavailable or the queue is full.
	bool sendText(std::string message);
	std::optional<std::string> receiveText();
	State state() const;
	std::string error() const;

private:
	void run(const std::string& host, unsigned short port, const std::string& path);
	void fail(std::string error);

	std::thread worker;
	std::atomic<bool> stopRequested{false};
	mutable std::mutex mutex;
	State connectionState = State::Idle;
	std::string lastError;
	std::vector<std::string> outgoing;
	std::deque<std::string> incoming;
	std::size_t outgoingBytes = 0;
	std::size_t incomingBytes = 0;
};
