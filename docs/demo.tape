# Reproducible terminal demo script for Charmbracelet VHS (https://github.com/charmbracelet/vhs)
# Usage:
#   cargo build --release --bin mqtt-in-rust
#   PATH="$PWD/target/release:$PATH" vhs docs/demo.tape

Output docs/demo.gif

Require mqtt-in-rust

Set Shell "bash"
Set FontSize 14
Set Width 1100
Set Height 640
Set Padding 14
Set Framerate 20
Set TypingSpeed 40ms
Set Theme "Catppuccin Mocha"

# Spawn a silent background traffic generator that waits for port 1883, then sends realistic MQTT 5.0 traffic
Hide
Type "bash docs/demo-traffic.sh >/dev/null 2>&1 &" Enter
Type "clear" Enter
Sleep 300ms
Show

# Launch mqtt-in-rust with WebSocket + live TUI inspector
Type "mqtt-in-rust serve --ws-port 8083 --tui" Enter
Sleep 4.5s

# Browse live messages and inspect auto-formatted JSON + MQTT 5.0 properties
Down
Sleep 1.0s
Down
Sleep 1.0s
Up
Sleep 1.0s

# Filter messages by topic
Type "/"
Type "room1"
Enter
Sleep 1.5s
Escape
Sleep 800ms

# Switch to [2] Clients view (shows live protocol versions & subscriptions)
Type "2"
Sleep 2.0s

# Switch to [3] Topic Tree view (shows hierarchy & RETAINED flags)
Type "3"
Sleep 1.8s
Down
Sleep 1.0s

# Show keyboard shortcuts help overlay
Type "?"
Sleep 1.5s
Escape
Sleep 500ms

# Cleanly exit TUI and broker
Type "q"
Sleep 500ms
