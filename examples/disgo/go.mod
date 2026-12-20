module github.com/oriel-beck/dgw/examples/disgo

go 1.27.5

replace (
	github.com/oriel-beck/dgw/core/go => ../../core/go
	github.com/oriel-beck/dgw/wrappers/disgo => ../../wrappers/disgo
)

require (
	github.com/disgoorg/disgo v0.18.15
	github.com/oriel-beck/dgw/core/go v0.0.0-00010101000000-000000000000
	github.com/oriel-beck/dgw/wrappers/disgo v0.0.0-00010101000000-000000000000
)

require (
	github.com/disgoorg/json v1.2.0 // indirect
	github.com/disgoorg/snowflake/v2 v2.0.3 // indirect
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/rabbitmq/amqp091-go v1.17.0 // indirect
	github.com/sasha-s/go-csync v0.0.0-20240107134140-fcbab37b09ad // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)
