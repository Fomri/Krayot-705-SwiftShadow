# SwiftShadow Peer Authentication Plan

## Project context

SwiftShadow is a peer-to-peer file-sharing learning project. The Messenger application is a small proof-of-concept used to demonstrate direct UDP communication and NAT hole punching between peers; it is not the product itself.

The project is intended for learning and demonstration to teachers and possibly the IDF. It is not currently intended to be a public commercial product.

## Decisions

- A Peer ID is an identifier, not proof of ownership. Knowing a Peer ID must not be enough to connect as that peer.
- Each peer will have a cryptographic key pair:
  - The private key stays with the peer.
  - The public key is associated with the Peer ID on the server.
  - During login, the server sends a fresh challenge and the peer signs it with the private key. The server verifies the signature using the stored public key.
- Use a signature-based identity mechanism, such as Ed25519. Diffie–Hellman alone is not authentication and is not a replacement for proving ownership of a peer identity.
- Google Authentication will be added as a backup/recovery option for a peer account. It should be linked to the peer identity and used to authorize recovery or adding a replacement device.
- Google Authentication is an additional recovery mechanism, not a reason to treat the Peer ID as secret. A Google account compromise could also affect recovery, so recovery actions must be designed carefully.
- Do not use a device or hardware identifier as an authentication credential. Such identifiers can be spoofed, may change, and can create privacy concerns.

## Suggested account and recovery flow

1. On peer creation, generate a key pair on the client.
2. Register the public key with the server and associate it with the new Peer ID.
3. Store the private key securely on the device, preferably using the operating system's secure key storage where practical.
4. Link a Google identity to the peer account through a verified server-side authentication flow.
5. If the private key is lost, require Google authentication before allowing the user to register a replacement key.
6. Consider allowing multiple authorized device keys for one peer account.
7. Record recovery and key-change events, and notify or otherwise make them visible to the user where practical.

Google recovery means trusting the linked Google account for recovery. The server must validate Google's authentication response; it must not trust an email address or identity claim supplied directly by the client.

## Abuse and resource protections

Authentication and abuse prevention are separate concerns. In addition to peer authentication:

- Rate-limit login attempts, new registrations, and recovery operations.
- Limit message sizes and validate all client-provided data.
- Monitor Cloudflare Worker and D1 usage.
- Consider limits on peer creation and cleanup of stale records.

These controls help reduce resource abuse, but do not guarantee protection from every denial-of-service attack.

## Cost and quota note

Google's published free allowance depends on the exact product and sign-in method. Google Identity Platform currently lists up to 50,000 monthly active users free for applicable providers; this means active users in a month, not total registered accounts. Confirm the current pricing, billing requirements, and limits for the chosen Google Authentication service before implementation.

Official references:

- [Google Identity Platform pricing](https://cloud.google.com/identity-platform/pricing)
- [Cloudflare Workers pricing](https://developers.cloudflare.com/workers/platform/pricing/)
- [Cloudflare D1 pricing](https://developers.cloudflare.com/d1/platform/pricing/)

## Scope

This is a learning-project security design, not a claim that the system is production-ready. Implement the key-based peer authentication and Google recovery flow incrementally, then test account creation, normal login, lost-key recovery, and unauthorized attempts.