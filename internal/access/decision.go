package access

type Decision struct {
	Allowed bool
	Code    string
	Reason  string
}

func Allow() Decision {
	return Decision{Allowed: true}
}

func Deny(reason string) Decision {
	return DenyCode("denied", reason)
}

func DenyCode(code, reason string) Decision {
	return Decision{Allowed: false, Code: code, Reason: reason}
}
