package context

// SetDraining is called under the topology write lock, excluding new selection.
func (u *UPF) SetDraining(value bool) { u.draining.Store(value) }
func (u *UPF) IsDraining() bool       { return u.draining.Load() }
func (u *UPF) IsRetired() bool        { return u.retired.Load() }
func (u *UPF) Retire() {
	u.retired.Store(true)
	u.CancelAssociation()
}

// DrainStatus includes IP reservations for sessions whose PFCP setup is still pending.
// The caller holds the topology write lock; releases can only reduce this count.
func (u *UPF) DrainStatus() (int64, bool) {
	var allocated int64
	seen := map[*UeIPPool]bool{}
	for _, slice := range u.SNssaiInfos {
		for _, dnn := range slice.DnnList {
			for _, pools := range [][]*UeIPPool{dnn.UeIPPools, dnn.StaticIPPools} {
				for _, p := range pools {
					if !seen[p] {
						allocated += p.allocated.Load()
						seen[p] = true
					}
				}
			}
		}
	}
	return allocated, u.IsDraining() && allocated == 0 && !u.HasSessionRules()
}

func (u *UPF) HasSessionRules() bool {
	rules := false
	u.pdrPool.Range(func(_, _ any) bool { rules = true; return false })
	return rules
}
