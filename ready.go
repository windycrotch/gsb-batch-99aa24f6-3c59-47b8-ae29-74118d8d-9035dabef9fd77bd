package warnlist

// Ready implements the ready.Readiness interface, once this flips to true CoreDNS
// assumes this plugin is ready for queries; it is not checked again.
//
// The receiver is a pointer because WarnlistPlugin contains synchronisation
// primitives and must never be copied.
func (wp *WarnlistPlugin) Ready() bool { return true }
