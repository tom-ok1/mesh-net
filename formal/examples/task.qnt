// Replay example only. Derive Task Lifecycle requirements separately with the user.
module task {
  // One owner, a valid pre-status Cancel at t=0, and an available assignee.
  // The clock stops once the owner forgets the cancellation.
  // Fixed Quint runs omit automatic MBT metadata. Record the input for replay.
  type Input = Init | Cancel({ remaining: int }) | Create | Receipt | Tick({ at: int })
  var input: Input
  var now: int
  var phase: str
  var reply: str
  var offered: int
  var done: int
  var closed: int

  // History for checking the contract. The Rust driver sees only the fields above.
  var deadline: int
  var acknowledged: bool
  var offers: int
  var requests: int

  action observe(response: str, offer: int, send: int, close: int): bool = all {
    reply' = response, offered' = offer, done' = send, closed' = close,
    offers' = offers + offer, requests' = requests + send,
  }

  action init = all {
    input' = Init, now' = 0, phase' = "absent", reply' = "none",
    offered' = 0, done' = 0, closed' = 0,
    deadline' = 0, acknowledged' = false, offers' = 0, requests' = 0,
  }

  action firstCancel(lifetime: int): bool = all {
    deadline == 0, input' = Cancel({ remaining: lifetime }),
    deadline' = lifetime, acknowledged' = false, now' = now,
    phase' = "cancelled", observe("cancelled", 0, 1, 0),
  }

  action cancelShort = firstCancel(5000)
  action cancelLong = firstCancel(90000)

  action cancel = all {
    input' = Cancel({ remaining: deadline }),
    phase == "cancelled",
    phase' = phase, now' = now, deadline' = deadline, acknowledged' = acknowledged,
    observe("cancelled", 0, 0, 0),
  }

  action create = all {
    input' = Create,
    deadline > 0,
    now' = now, deadline' = deadline, acknowledged' = acknowledged,
    if (phase == "absent")
      all { phase' = "pending", observe("pending", 1, 0, 0) }
    else
      all { phase' = phase, observe(phase, 0, 0, 0) },
  }

  action receipt = all {
    input' = Receipt,
    phase == "cancelled", not(acknowledged),
    phase' = phase, now' = now, deadline' = deadline, acknowledged' = true,
    observe("none", 0, 0, 0),
  }

  val nextTime =
    if (now < 4999) 4999 else if (now < 5000) 5000
    else if (now < 59999) 59999 else if (now < 60000) 60000
    else if (now < 89999) 89999 else if (now < 90000) 90000
    else 90001

  action tick = all {
    input' = Tick({ at: nextTime }),
    phase == "cancelled", now < 90001,
    now' = nextTime, deadline' = deadline, acknowledged' = acknowledged,
    if (acknowledged and nextTime >= deadline and nextTime >= 60000)
      all { phase' = "absent", observe("none", 0, 0, 1) }
    else
      all { phase' = phase, observe("none", 0, 0, 0) },
  }

  action step = any { cancelShort, cancelLong, cancel, create, receipt, tick }

  val safety = and {
    requests == (if (deadline == 0) 0 else 1),
    offers == (if (phase == "pending") 1 else 0),
    deadline > 0 and phase != "cancelled" implies
      (acknowledged and now >= (if (deadline == 5000) 60000 else 90000)),
    closed == 1 implies phase == "absent",
    reply != "none" implies reply == phase,
  }

  run shortTest = init.then(cancelShort).then(cancel).then(receipt)
    .then(tick).then(tick).then(tick).then(create)
    .expect(phase == "cancelled").then(tick)
    .expect(closed == 1).then(create)
    .expect(offered == 1).then(create)
    .expect(offered == 0 and safety)

  run longTest = init.then(cancelLong).then(receipt)
    .then(tick).then(tick).then(tick).then(tick).then(tick).then(create)
    .expect(phase == "cancelled").then(tick)
    .expect(closed == 1).then(create)
    .expect(offered == 1 and safety)

  run lateReceiptTest = init.then(cancelLong)
    .then(tick).then(tick).then(tick).then(tick).then(tick).then(tick)
    .then(create).then(receipt).then(tick).then(create)
    .expect(offered == 1 and safety)
}
