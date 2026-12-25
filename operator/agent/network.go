// SPDX-License-Identifier: Apache-2.0

package agent

// Agent network modes (Config.Network, ZENTHROS_NETWORK).
const (
	NetworkTailscale = "tailscale"
	NetworkDirect    = "direct"
	// NetworkTailscaleUserspace is a Tailscale node inside the agent itself
	// (pkg/tsnode): the tailnet for a container with no TUN device and no
	// root. Config.Dial carries every connection to the controller.
	NetworkTailscaleUserspace = "tailscale-userspace"
)
