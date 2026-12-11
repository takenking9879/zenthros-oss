// SPDX-License-Identifier: Apache-2.0

package backend

import "time"

// StoreKeys are the hub's store credentials for one Workspace's prefix of
// the store, and when they stop working.
// As JSON, what a renewal's sealed answer opens to, without the expiry it
// carries apart.
type StoreKeys struct {
	AccessKeyID     string    `json:"accessKeyId"`
	SecretAccessKey string    `json:"secretAccessKey"`
	SessionToken    string    `json:"sessionToken"`
	Expires         time.Time `json:"-"`
}

// Value is the credential that lands at env (AWS_ACCESS_KEY_ID,
// AWS_SECRET_ACCESS_KEY or AWS_SESSION_TOKEN).
func (k StoreKeys) Value(env string) string {
	switch env {
	case "AWS_ACCESS_KEY_ID":
		return k.AccessKeyID
	case "AWS_SECRET_ACCESS_KEY":
		return k.SecretAccessKey
	case "AWS_SESSION_TOKEN":
		return k.SessionToken
	}
	return ""
}
