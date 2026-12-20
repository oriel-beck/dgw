module github.com/oriel-beck/dgw/test/conformance/go

go 1.27.5

replace github.com/oriel-beck/dgw/core/go => ../../../core/go

require github.com/oriel-beck/dgw/core/go v0.0.0-00010101000000-000000000000

require github.com/rabbitmq/amqp091-go v1.17.0 // indirect
