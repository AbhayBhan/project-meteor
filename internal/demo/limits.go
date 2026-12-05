package demo

import (
	"net/http"
	"net/netip"
	"time"
)

const (
	maxSenders       = 2
	clientRunLimit   = 4
	clientRunWindow  = time.Minute
	sharedRunCredits = 12
	sharedRefill     = 2 * time.Minute
	senderRetry      = 2 * time.Second
)

type clientQuota struct {
	starts  []time.Time
	sending bool
}

type sharedBudget struct {
	available  int
	nextRefill time.Time
}

type admissionLimit struct {
	wait    time.Duration
	code    string
	message string
}

// reserveSender runs under Server.mu. Rejected starts never consume credits.
func (s *Server) reserveSender(client netip.Addr, now time.Time) (*clientQuota, admissionLimit) {
	for address, quota := range s.clients {
		for len(quota.starts) > 0 && now.Sub(quota.starts[0]) >= clientRunWindow {
			quota.starts = quota.starts[1:]
		}
		if len(quota.starts) == 0 && !quota.sending {
			delete(s.clients, address)
		}
	}

	quota := s.clients[client]
	if quota != nil {
		if quota.sending {
			return nil, admissionLimit{senderRetry, "demo_client_active", "Your connection already has a burst sending."}
		}
		if len(quota.starts) >= clientRunLimit {
			wait := quota.starts[0].Add(clientRunWindow).Sub(now)
			return nil, admissionLimit{wait, "demo_client_rate", "Your connection has reached four starts in the last minute."}
		}
	}
	if s.sending >= maxSenders {
		return nil, admissionLimit{senderRetry, "demo_capacity", "Both demo sender slots are busy."}
	}
	s.budget.refill(now)
	if s.budget.available == 0 {
		return nil, admissionLimit{s.budget.nextRefill.Sub(now), "demo_shared_rate", "The shared demo burst budget is replenishing."}
	}

	if quota == nil {
		quota = &clientQuota{}
		s.clients[client] = quota
	}
	quota.starts = append(quota.starts, now)
	quota.sending = true
	s.sending++
	s.budget.available--
	return quota, admissionLimit{}
}

func (b *sharedBudget) refill(now time.Time) {
	switch {
	case b.nextRefill.IsZero():
		b.available = sharedRunCredits
		b.nextRefill = now.Add(sharedRefill)
	case !now.Before(b.nextRefill):
		refills := 1 + int(now.Sub(b.nextRefill)/sharedRefill)
		b.available = min(sharedRunCredits, b.available+refills)
		b.nextRefill = b.nextRefill.Add(time.Duration(refills) * sharedRefill)
	}
}

func clientAddress(r *http.Request, trustForwarding bool) netip.Addr {
	remote, _ := netip.ParseAddrPort(r.RemoteAddr)
	peer := remote.Addr().Unmap()
	address := peer
	if trustForwarding && (peer.IsPrivate() || peer.IsLoopback()) {
		// Azure's first public proxy writes exactly one address from its
		// connection and discards the client's X-Forwarded-For value.
		if forwarded := r.Header.Values("X-Forwarded-For"); len(forwarded) == 1 {
			if ip, err := netip.ParseAddr(forwarded[0]); err == nil && ip.Zone() == "" {
				address = ip.Unmap()
			}
		}
	}
	if address.Is6() {
		// IPv6 hosts can use many addresses within the same client subnet.
		address = netip.PrefixFrom(address.WithZone(""), 64).Masked().Addr()
	}
	return address
}
