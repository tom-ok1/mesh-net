# Security

What the mesh protects, from whom, and what it leaves to others. A review judges a
change against this file; a change that makes a line here false changes the line too.

## Who is trusted with what

| Who | Trusted with |
|---|---|
| The issuer: whoever holds its seed | Everything. It decides which key is which node. The seed stays off the nodes |
| A member: a node whose record the issuer signed | Relaying. It carries the traffic of others, and can read, drop, delay, replay or forge a message it relays (below) |
| Whoever may open the application socket | Every call of `mesh.v1.Mesh`, in the name of the node |
| Whoever may open the admin socket | Reading the node's links, routes, peers, counts and log |
| Anyone else on the network | Nothing. They can send bytes, and can jam or cut a link |

## What is kept

- **Only members link.** Each end of a link proves its key in a TLS 1.3 handshake, with
  Ed25519 raw public keys, and the other end holds a record of that key signed by the
  issuer. This holds for every link: a raw channel is secured the same way as QUIC.
- **An outsider on the path reads and changes nothing** of what a link carries.
- **Statements that travel the mesh carry their origin's signature**, bound to the mesh:
  link state, announcements and published messages. A member that passes one on cannot
  change its content or make one in the name of another node. The remaining lifetime of a
  link state and the hop limit of a published message are outside the signature, because
  every hop lowers them: a member can shorten or lengthen those.
- **What a peer or an outsider sends does not crash a node.** In messaging, lengths, queues,
  tables and retries have limits. Input past a limit, or that does not decode, is dropped.
  On a link it is counted too.
- **The seed of a node stays in its file.** `keygen` makes it with mode 0600, `run` warns
  when others than its owner can read it, and nothing in this repository logs it.
- **A socket admits the users its group or mode names**, and `run` refuses one that others
  may write to.

## What is not kept

These are known. They are not findings, unless a change claims otherwise.

- **Requests, responses and notifications are not signed or encrypted end to end.** Links
  encrypt them hop by hop. A member that relays one can read it, and can forge its sender,
  as long as it names another member. An application that does not trust every member with
  its payloads signs or encrypts them itself.
- **A published message is signed, not secret.** Every member that relays it can read it.
- **A member is not removed while a node runs.** A node reads the records at its start. To
  shut out a lost key, take its record out of the files of every node, or rotate the key,
  and restart them.
- **An old link state of a node can be played again.** Nothing in two statements tells which
  run of a node is the newer when its clock was set back or had been ahead. If a node was
  away for longer than the 120 s a link state lives and now numbers its statements lower than
  an earlier run did, a member that kept one of that run can play it again. The routes to the
  node are gone until it hears that and states itself anew, about a round trip, and
  the log and applications on the messaging layer are told that it restarted. Each kept
  statement does this once.
- **Discovery is public.** Announcements on a segment show node ids and addresses to
  whoever listens there.
- **Jamming and flooding.** The mesh routes around a dead link if there is another way. It
  does not hold a link up against someone who can fill it.
- **A member can crowd out the entities of others.** A node holds at most 16 MiB of other
  nodes' entities, and one origin can take about half of it; several together can fill it.
  A node without room refuses new entities and records that grow, and counts them in
  `entities_dropped`. Any member with a lower id can take an entity over, and takeovers of
  a node's own entities are taken even past the 16 MiB.
- **`/metrics` has no authentication.** It is off by default; bind it to an address only
  the scraper reaches.
- **Root on the machine, and meshd's own user**, can read the seed and be the node.
