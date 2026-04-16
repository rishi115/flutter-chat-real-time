# flutter-real-time-chat

Production-tested patterns for building real-time chat and messaging features in Flutter.

## What This Skill Teaches Your AI Agent

- WebSocket connection lifecycle with `web_socket_channel`
- Connection state machines with validated transitions
- Ping/pong keep-alive (15s interval, 3s timeout)
- Automatic reconnection with atomic duplicate prevention
- Operation queuing to prevent connect/disconnect race conditions
- Echo prevention (filtering events from the same device)
- Listener-based event architecture with mixin patterns
- Message type hierarchies with polymorphic JSON serialization
- Typing indicators with debounced start/end
- Read/delivery receipts with batching
- Keyboard-aware message list layout (the `resizeToAvoidBottomInset` trap)
- Rich text formatting pipeline (WYSIWYG → markdown → styled rendering)
- BLoC-based chat component architecture

## Install

```bash
npx skills add cometchat/flutter-real-time-chat-skill
```

## Tech Stack

- Flutter >=2.5.0
- Dart >=2.17.0
- `web_socket_channel` for WebSocket transport
- `flutter_bloc` for state management (examples)
- Works with any chat backend (not tied to a specific provider)

## Example Prompts

Try these after installing:

- "Build a WebSocket client for my chat app with auto-reconnection"
- "Add typing indicators to my Flutter chat screen"
- "Why am I getting double keyboard compensation in my message list?"
- "Create a message model hierarchy with text, image, and custom types"
- "Set up ping/pong keep-alive for my WebSocket connection"
- "How should I structure listeners so multiple screens can receive messages independently?"

## Origin

Extracted from production SDKs at [CometChat](https://www.cometchat.com/) that handle millions of real-time messages. These patterns are battle-tested across Android, iOS, and Flutter.

## License

MIT
