package main

import "time"

func (b *Broker) startRedeliveryLoop() {
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		for range ticker.C {
			b.Mu.RLock()
			topics := make([]*Topic, 0, len(b.Topics))
			for _, t := range b.Topics {
				topics = append(topics, t)
			}
			b.Mu.RUnlock()

			now := time.Now()
			for _, t := range topics {
				t.Mu.Lock()
				for _, g := range t.GroupStates {
					for id, deliveredAt := range g.Pending {
						if now.Sub(deliveredAt) > b.DeliveryTimeout {
							delete(g.Pending, id)
						}
					}
				}
				t.Mu.Unlock()
			}
		}
	}()
}
