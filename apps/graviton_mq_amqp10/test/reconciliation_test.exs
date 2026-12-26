defmodule GravitonMQ.AMQP10.ReconciliationTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.AMQP10.{Codec, Outcome, Reconciliation}
  alias GravitonMQ.AMQP10.DeliveryState.Received
  alias GravitonMQ.AMQP10.Performative.Attach
  alias GravitonMQ.AMQP10.Value, as: V

  defp attach(role, entries, incomplete \\ false) do
    %Attach{
      name: V.string("resume"),
      role: V.boolean(role == :receiver),
      handle: V.uint(if(role == :sender, do: 17, else: 21)),
      initial_delivery_count: if(role == :sender, do: V.uint(44)),
      unsettled: V.map(entries),
      incomplete_unsettled: V.boolean(incomplete)
    }
  end

  defp wire(attach) do
    assert {:ok, encoded} = Codec.Attach.encode(attach)
    assert {:ok, decoded, <<>>} = Codec.Attach.decode(encoded)
    decoded
  end

  defp state(state) do
    assert {:ok, value} = Codec.DeliveryState.encode_value(state, :value_encode, :invalid_value)
    value
  end

  defp received(n, offset),
    do: %Received{section_number: V.uint(n), section_offset: V.ulong(offset)}

  test "both roles match actual decoded Attach entries by tag and distinguish null from absence" do
    a = V.binary(<<0, 255>>)
    b = V.binary("")
    c = V.binary(:binary.copy(<<1>>, 32))
    sender = wire(attach(:sender, [{a, V.null()}, {b, V.null()}]))
    receiver = wire(attach(:receiver, [{c, state(%Outcome.Accepted{})}, {b, V.null()}]))

    assert {:ok,
            %{
              actions: [{^a, :unknown_outcome}, {^b, {:resume, nil}}, {^c, :ignore}],
              reattach?: false
            }} = Reconciliation.plan(:sender, sender, receiver)

    assert {:ok,
            %{
              actions: [{^c, :settle}, {^b, {:await_resume, nil}}, {^a, :ignore}],
              reattach?: false
            }} = Reconciliation.plan(:receiver, receiver, sender)
  end

  test "an absent unsettled field cannot prove an empty set" do
    sender = wire(attach(:sender, []))
    receiver = wire(attach(:receiver, []))

    assert {:ok, %{actions: [], reattach?: false}} =
             Reconciliation.plan(:sender, sender, receiver)

    for absent <- [nil, V.null()] do
      assert {:error, :missing_unsettled_map} =
               Reconciliation.plan(:sender, sender, %{receiver | unsettled: absent})

      assert {:error, :missing_unsettled_map} =
               Reconciliation.plan(:sender, %{sender | unsettled: absent}, receiver)
    end
  end

  test "incomplete maps defer only inconclusive actions and always require another attachment" do
    a = V.binary("a")
    b = V.binary("b")
    c = V.binary("c")

    for ours <- [false, true], theirs <- [false, true] do
      sender = wire(attach(:sender, [{a, V.null()}, {b, V.null()}], ours))
      receiver = wire(attach(:receiver, [{b, V.null()}, {c, V.null()}], theirs))
      assert {:ok, plan} = Reconciliation.plan(:sender, sender, receiver)
      assert plan.reattach? == (ours or theirs)

      assert plan.actions == [
               {a, if(theirs, do: :defer, else: :unknown_outcome)},
               {b, {:resume, nil}},
               {c, if(ours, do: :defer, else: :ignore)}
             ]

      assert {:ok, reverse} = Reconciliation.plan(:receiver, receiver, sender)
      assert reverse.reattach? == plan.reattach?

      assert reverse.actions == [
               {b, {:await_resume, nil}},
               {c, if(ours, do: :defer, else: :settle)},
               {a, if(theirs, do: :defer, else: :ignore)}
             ]
    end
  end

  test "a terminal sender cannot change outcome or retransmit payload" do
    a = V.binary("settled")
    b = V.binary("conflict")
    c = V.binary("agreed")
    d = V.binary("aborted")
    accepted = state(%Outcome.Accepted{})
    released = state(%Outcome.Released{})
    sender = wire(attach(:sender, [{a, accepted}, {b, released}, {c, accepted}, {d, accepted}]))
    receiver = wire(attach(:receiver, [{b, accepted}, {c, accepted}, {d, V.null()}]))

    assert {:ok,
            %{
              actions: [
                {^a, :settle},
                {^b, {:resume, %Outcome.Released{}}},
                {^c, {:resume, %Outcome.Accepted{}}},
                {^d, :abort}
              ]
            }} =
             Reconciliation.plan(:sender, sender, receiver)
  end

  test "terminal receiver outcomes resume without a new send or an invented success" do
    tag = V.binary("terminal")
    sender = wire(attach(:sender, [{tag, V.null()}]))

    for outcome <- [
          %Outcome.Accepted{},
          %Outcome.Rejected{},
          %Outcome.Released{},
          %Outcome.Modified{delivery_failed?: true}
        ] do
      receiver = wire(attach(:receiver, [{tag, state(outcome)}]))

      assert {:ok, %{actions: [{^tag, {:resume, ^outcome}}]}} =
               Reconciliation.plan(:sender, sender, receiver)
    end

    symbolic = V.described(V.symbol("amqp:accepted:list"), V.list([]))

    assert {:ok, %{actions: [{^tag, {:resume, %Outcome.Accepted{}}}]}} =
             Reconciliation.plan(:sender, sender, attach(:receiver, [{tag, symbolic}]))
  end

  test "only retained data at or before the receiver position permits a payload resume" do
    tag = V.binary("progress")
    peer = received(2, 100)
    receiver = wire(attach(:receiver, [{tag, state(peer)}]))

    for {source, result} <- [
          {received(1, 300), {:resume, peer}},
          {received(2, 100), {:resume, peer}},
          {received(2, 101), :abort},
          {received(3, 0), :abort}
        ] do
      sender = wire(attach(:sender, [{tag, state(source)}]))
      assert {:ok, %{actions: [{^tag, ^result}]}} = Reconciliation.plan(:sender, sender, receiver)
    end
  end

  test "limit applies to distinct delivery tags in the union of both maps" do
    a = {V.binary("a"), V.null()}
    b = {V.binary("b"), V.null()}
    sender = attach(:sender, [a])
    assert {:ok, _} = Reconciliation.plan(:sender, sender, attach(:receiver, [a]), 1)

    assert {:error, :unsettled_limit} =
             Reconciliation.plan(:sender, sender, attach(:receiver, [b]), 1)

    assert {:error, :unsettled_limit} =
             Reconciliation.plan(:sender, sender, attach(:receiver, [a, b]), 1)

    assert {:error, :invalid_reconciliation} =
             Reconciliation.plan(:sender, sender, attach(:receiver, []), 0)
  end

  test "rejects wrong identities, roles, malformed states, malformed maps and duplicate tags" do
    sender = attach(:sender, [])
    receiver = attach(:receiver, [])

    for bad <- [sender, %{receiver | name: V.string("other")}] do
      assert {:error, :link_mismatch} = Reconciliation.plan(:sender, sender, bad)
    end

    for bad <- [V.null(), V.string("tag"), V.binary(:binary.copy("x", 33))] do
      assert {:error, :invalid_delivery_tag} =
               Reconciliation.plan(:sender, sender, attach(:receiver, [{bad, V.null()}]))
    end

    item = {V.binary("t"), V.null()}

    assert {:error, :duplicate_delivery_tag} =
             Reconciliation.plan(:sender, sender, attach(:receiver, [item, item]))

    assert {:error, :invalid_delivery_state} =
             Reconciliation.plan(:sender, sender, attach(:receiver, [{V.binary("t"), V.uint(3)}]))

    assert {:error, :invalid_unsettled_map} =
             Reconciliation.plan(:sender, sender, %{receiver | unsettled: V.list([])})

    assert {:error, :invalid_incomplete_unsettled} =
             Reconciliation.plan(:sender, sender, %{receiver | incomplete_unsettled: V.uint(1)})
  end
end
