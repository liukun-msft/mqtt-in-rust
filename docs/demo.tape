# Reproducible terminal demo script for Charmbracelet VHS (https://github.com/charmbracelet/vhs)
# Usage:
#   cargo build --release
#   vhs docs/demo.tape

Output docs/demo.gif

Require mqtt-in-rust

Set Shell "bash"
Set FontSize 14
Set Width 1200
Set Height 720
Set Padding 16
Set Theme "Catppuccin Mocha"

# Start a background traffic generator once the broker is listening
Hide
Type "(sleep 2 && mqtt-in-rust sub --protocol 5 -t 'sensors/#' -q 1 -n 5 >/dev/null 2>&1 &)" Enter
Type "(sleep 2.5 && mqtt-in-rust pub --protocol 5 -t 'sensors/room1/temp' -m '{\"temp\":23.5,\"humidity\":48,\"ok\":true}' -q 1 --retain --content-type application/json --user-prop unit=celsius)" Enter
Type "(sleep 3.2 && mqtt-in-rust pub --protocol 5 -t 'sensors/room2/temp' -m '{\"temp\":21.8,\"humidity\":52,\"ok\":true}' -q 2 --content-type application/json)" Enter
Type "(sleep 4.0 && mqtt-in-rust pub --protocol 5 -t 'alerts/gateway' -m 'reconnected after 120ms' -q 1)" Enter
Show

# Launch mqtt-in-rust with WebSocket + live TUI inspector
Type "mqtt-in-rust serve --ws-port 8083 --tui" Enter
Sleep 5s

# Browse live messages and inspect auto-formatted JSON payload + MQTT 5.0 properties
Down
Sleep 1.2s
Up
Sleep 1.2s

# Filter messages by topic
Type "/"
Type "room1"
Enter
Sleep 1.5s
Escape
Sleep 800ms

# Switch to [2] Clients view
Type "2"
Sleep 2s

# Switch to [3] Topic Tree view
Type "3"
Sleep 2s

# Show keyboard help overlay
Type "?"
Sleep 1.5s
Escape
Sleep 500ms

# Cleanly exit TUI and broker
Type "q"
Sleep 500ms
