module github.com/go-hypercube/hypercube-broadcast/examples/authenticated

go 1.27.5

require (
	github.com/coder/websocket v1.8.16
	github.com/go-hypercube/go-hypercube v0.0.0-20261230120421-330120d09b00
	github.com/go-hypercube/hypercube-auth v0.4.1-0.20261231073008-85a275b8e439
	github.com/go-hypercube/hypercube-broadcast v0.2.2-0.20261230120639-c1aa62cfa069
	github.com/go-hypercube/hypercube-broadcast-memory v0.1.1-0.20261230120639-a7488ff5f824
	github.com/go-hypercube/hypercube-broadcast-nats v0.2.1-0.20261231072730-6d0da818ce18
	github.com/go-hypercube/hypercube-broadcast-redis v0.2.1-0.20261230120639-1460d77e3279
	github.com/go-hypercube/hypercube-broadcast-valkey v0.2.1-0.20261230120639-d58e2fd2c8c2
	github.com/go-hypercube/hypercube-cache-memory v0.2.0
	github.com/go-hypercube/hypercube-cache-sql v0.0.0
	github.com/go-hypercube/hypercube-mail v0.3.1-0.20261230120640-8539b164dbb9
	github.com/go-hypercube/hypercube-notification v0.3.1-0.20261231072852-78a6998e9179
	github.com/go-hypercube/hypercube-queue-memory v0.0.0
	github.com/go-hypercube/hypercube-queue-sql v0.0.0
	github.com/go-hypercube/hypercube-ratelimiter-sql v0.0.0
	github.com/mattn/go-sqlite3 v1.14.52
	github.com/nats-io/nats.go v1.56.0
	github.com/redis/go-redis/v9 v9.21.0
	github.com/valkey-io/valkey-go v1.0.77
)

require (
	github.com/boombuler/barcode v1.0.1-0.20190219062509-6c824513bacc // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/coreos/go-oidc/v3 v3.21.0 // indirect
	github.com/gabriel-vasile/mimetype v1.4.16 // indirect
	github.com/go-co-op/gocron/v2 v2.22.0 // indirect
	github.com/go-hypercube/hypercube-sms v0.3.1-0.20261230120641-34a64f44790c // indirect
	github.com/go-jose/go-jose/v4 v4.1.4 // indirect
	github.com/go-playground/locales v0.14.2 // indirect
	github.com/go-playground/universal-translator v0.18.2 // indirect
	github.com/go-playground/validator/v10 v10.30.6 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/gorilla/csrf v1.7.3 // indirect
	github.com/gorilla/schema v1.4.1 // indirect
	github.com/gorilla/securecookie v1.1.2 // indirect
	github.com/jonboulle/clockwork v0.5.0 // indirect
	github.com/klauspost/compress v1.20.4 // indirect
	github.com/leodido/go-urn v1.5.0 // indirect
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/ngrok/sqlmw v0.0.0-20220520173518-97c9c04efc79 // indirect
	github.com/nicksnyder/go-i18n/v2 v2.7.0 // indirect
	github.com/pelletier/go-toml/v2 v2.4.3 // indirect
	github.com/pquerna/otp v1.5.0 // indirect
	github.com/robfig/cron/v3 v3.0.1 // indirect
	github.com/ugorji/go/codec v1.3.2 // indirect
	github.com/yuin/goldmark v1.8.7 // indirect
	go.mongodb.org/mongo-driver/v2 v2.10.1 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/mod v0.41.0 // indirect
	golang.org/x/oauth2 v0.38.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/go-hypercube/hypercube-broadcast => ../..

replace github.com/go-hypercube/go-hypercube => ../../../go-hypercube

replace github.com/go-hypercube/hypercube-broadcast-memory => ../../../hypercube-broadcast-memory

replace github.com/go-hypercube/hypercube-cache-sql => ../../../hypercube-cache-sql

replace github.com/go-hypercube/hypercube-queue-memory => ../../../hypercube-queue-memory

replace github.com/go-hypercube/hypercube-auth => ../../../hypercube-auth

replace github.com/go-hypercube/hypercube-ratelimiter-sql => ../../../hypercube-ratelimiter-sql

replace github.com/go-hypercube/hypercube-ratelimiter-memory => ../../../hypercube-ratelimiter-memory

replace github.com/go-hypercube/hypercube-ratelimiter-redis => ../../../hypercube-ratelimiter-redis

replace github.com/go-hypercube/hypercube-ratelimiter-valkey => ../../../hypercube-ratelimiter-valkey

replace github.com/go-hypercube/hypercube-cache-memory => ../../../hypercube-cache-memory

replace github.com/go-hypercube/hypercube-broadcast-redis => ../../../hypercube-broadcast-redis

replace github.com/go-hypercube/hypercube-broadcast-valkey => ../../../hypercube-broadcast-valkey

replace github.com/go-hypercube/hypercube-broadcast-nats => ../../../hypercube-broadcast-nats

replace github.com/go-hypercube/hypercube-notification => ../../../hypercube-notification

replace github.com/go-hypercube/hypercube-mail => ../../../hypercube-mail

replace github.com/go-hypercube/hypercube-sms => ../../../hypercube-sms

replace github.com/go-hypercube/hypercube-queue-sql => ../../../hypercube-queue-sql
