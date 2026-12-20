module github.com/oriel-beck/dgw/examples/discordgo

go 1.27.5

replace (
	github.com/oriel-beck/dgw/core/go => ../../core/go
	github.com/oriel-beck/dgw/wrappers/discordgo => ../../wrappers/discordgo
)

require (
	github.com/bwmarrin/discordgo v0.29.0
	github.com/oriel-beck/dgw/core/go v0.0.0-00010101000000-000000000000
	github.com/oriel-beck/dgw/wrappers/discordgo v0.0.0-00010101000000-000000000000
)

require (
	github.com/gorilla/websocket v1.4.2 // indirect
	github.com/rabbitmq/amqp091-go v1.17.0 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)
