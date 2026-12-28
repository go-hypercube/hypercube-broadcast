package sse

// numericOptionFields lists bounded numeric options normalized against defaults.
func numericOptionFields() []string {
	return []string{"RecheckInterval", "CallbackTimeout", "HeartbeatInterval", "WriteTimeout", "MaxConnectionLifetime", "ShutdownTimeout", "ReconnectMinDelay", "ReconnectMaxDelay", "RetryInterval", "MaxEventBytes", "ClientBufferEvents", "ClientBufferBytes", "MaxConnections", "MaxConnectionsPerIdentity", "MaxChannelsPerConnection", "MaxActiveChannels", "MaxURLBytes"}
}
