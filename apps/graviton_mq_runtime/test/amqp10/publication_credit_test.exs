defmodule GravitonMQ.Runtime.AMQP10.PublicationCreditTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Runtime.AMQP10.PublicationCredit

  @busy %{
    config: %{profile: :local_durable},
    publications: %{q: 4},
    publishing_links: %{q: 1},
    consumer_progress: %{q: 500},
    next_grant: %{},
    retire_progress: %{}
  }
  @due %{queue: :q, credit_due: 0}
  @queue %{consumers: 1, ready: 0, free_messages: 100}

  test "empty claim retries cannot hold up producers without actual progress" do
    state = %{@busy | consumer_progress: %{}}
    route = %{@due | credit_due: nil}
    queue = %{@queue | ready: 4, consumers: 2}
    retry = fn state, time -> PublicationCredit.progress(state, :q, :request, time) end
    first = retry.(state, -600)
    assert :defer = PublicationCredit.decide(first, route, queue, -101)
    stalled = Enum.reduce(-550..0//50, first, &retry.(&2, &1))
    assert :grant = PublicationCredit.decide(stalled, route, queue, 0)
    active = PublicationCredit.progress(stalled, :q, :claim, 10)
    assert :defer = PublicationCredit.decide(active, route, queue, 509)
    assert :grant = PublicationCredit.decide(retry.(active, 510), route, queue, 510)
    retired = PublicationCredit.progress(active, :q, :retire, 520)
    assert :defer = PublicationCredit.decide(retired, route, queue, 1019)
    assert :grant = PublicationCredit.decide(retired, route, queue, 1020)
    memory = put_in(state.config.profile, :memory)
    assert ^memory = retry.(memory, 10)
    assert ^memory = PublicationCredit.progress(memory, :q, :claim, 20)
    assert %{consumer_progress: %{q: 130}} = PublicationCredit.progress(memory, :q, :retire, 30)
  end

  test "64 simultaneous deadlines allow only one probe per queue interval" do
    {grants, state} =
      Enum.map_reduce(1..64, @busy, fn _, state ->
        case PublicationCredit.decide(state, @due, @queue, 0) do
          {:probe, next} -> {1, put_in(state.next_grant[:q], next)}
          :defer -> {0, state}
        end
      end)

    assert Enum.sum(grants) == 1
    assert :defer = PublicationCredit.decide(state, @due, @queue, 99)
    assert {:probe, 200} = PublicationCredit.decide(state, @due, @queue, 100)
    assert :grant = PublicationCredit.decide(state, @due, @queue, 500)
    assert :grant = PublicationCredit.decide(state, @due, %{@queue | consumers: 0, ready: 100}, 1)
  end

  test "a slow, retiring consumer is not outpaced by expired publisher probes" do
    # Every 100 ms an overdue publisher can immediately use a new grant.
    # Every 200 ms the sole consumer frees a slot. No pre-existing grants.
    state = put_in(@busy.publications.q, 0)

    {_, ready, accepted} =
      Enum.reduce(0..59_900//100, {state, 2, 0}, fn now, {state, ready, accepted} ->
        {state, ready} =
          if rem(now, 200) == 0 do
            {PublicationCredit.progress(state, :q, :retire, now), ready - 1}
          else
            {state, ready}
          end

        case PublicationCredit.decide(state, @due, %{@queue | ready: ready}, now) do
          :grant -> {state, ready + 1, accepted + 1}
          :defer -> {state, ready, accepted}
          {:probe, next} -> {put_in(state.next_grant[:q], next), ready + 1, accepted + 1}
        end
      end)

    assert {ready, accepted} == {2, 300}
  end

  test "the probe guard tracks retirement separately from claims and outstanding grants" do
    queue = %{@queue | ready: 2}
    retiring = PublicationCredit.progress(@busy, :q, :retire, 0)
    assert :defer = PublicationCredit.decide(retiring, @due, queue, 499)
    # A shallow queue with idle credits still needs a way to make progress.
    assert {:probe, 400} = PublicationCredit.decide(retiring, @due, @queue, 300)
    # Repeated claim/release cycles cannot block publishers indefinitely.
    retrying = PublicationCredit.progress(retiring, :q, :claim, 400)
    assert {:probe, 600} = PublicationCredit.decide(retrying, @due, queue, 500)
    assert :grant = PublicationCredit.decide(retiring, @due, queue, 500)
    assert :grant = PublicationCredit.decide(retiring, @due, %{queue | consumers: 0}, 1)
  end

  test "available slots need a low backlog, idle and memory queues keep their existing fallback" do
    waiting = %{@due | credit_due: nil}
    state = put_in(@busy.publications.q, 3)
    assert :grant = PublicationCredit.decide(state, waiting, @queue, 0)
    assert :defer = PublicationCredit.decide(state, waiting, %{@queue | ready: 2}, 0)
    assert :grant = PublicationCredit.decide(@busy, waiting, %{@queue | consumers: 2}, 0)

    assert :grant =
             PublicationCredit.decide(
               put_in(state.config.profile, :memory),
               @due,
               %{@queue | ready: 2},
               0
             )

    assert :grant =
             PublicationCredit.decide(%{@busy | consumer_progress: %{}}, waiting, @queue, -1)
  end

  test "a status wave shares its remaining slots across ready messages and in-flight grants" do
    waiting = %{@due | credit_due: nil}

    for {ready, free, expected} <- [{0, 100, 4}, {1, 100, 3}, {1, 2, 2}, {0, 1, 1}, {2, 100, 0}] do
      queue = %{@queue | ready: ready, free_messages: free}

      state =
        Enum.reduce(1..64, put_in(@busy.publications.q, 0), fn _, state ->
          case PublicationCredit.decide(state, waiting, queue, 0) do
            :grant -> update_in(state.publications.q, &(&1 + 1))
            :defer -> state
          end
        end)

      assert state.publications.q == expected
    end
  end

  test "multi-credit windows share pressure and the idle fallback adds only one slot" do
    queue = %{@queue | consumers: 4}
    assert 12 == PublicationCredit.window(@busy, @due, queue, 16, 0)
    assert 8 == PublicationCredit.window(@busy, @due, %{queue | ready: 4}, 16, 0)
    assert 2 == PublicationCredit.window(@busy, @due, %{queue | free_messages: 6}, 16, 0)
    assert 16 == PublicationCredit.window(@busy, @due, %{queue | consumers: 0}, 16, 0)

    state =
      Enum.reduce(1..64, put_in(@busy.publications.q, 0), fn _, state ->
        assert :grant = PublicationCredit.decide(state, @due, queue, 501)
        slots = PublicationCredit.window(state, @due, queue, 16, 0)
        update_in(state.publications.q, &(&1 + slots))
      end)

    assert state.publications.q == 16 + 63
  end

  test "a lone publisher uses shorter rounds only while consumers retire messages" do
    state = put_in(@busy.publications.q, 0)
    queue = %{@queue | consumers: 4}
    claimed = PublicationCredit.progress(state, :q, :claim, -300)
    assert 16 == PublicationCredit.window(claimed, @due, queue, 16, -200)
    active = PublicationCredit.progress(claimed, :q, :retire, -200)
    assert 8 == PublicationCredit.window(active, @due, queue, 16, -199)
    assert 6 == PublicationCredit.window(active, @due, %{queue | ready: 2}, 16, 0)
    assert 4 == PublicationCredit.window(active, @due, %{queue | ready: 7}, 16, 299)
    assert 2 == PublicationCredit.window(active, @due, %{queue | free_messages: 2}, 16, 299)
    assert 1 == PublicationCredit.window(active, @due, queue, 1, 299)
    assert 16 == PublicationCredit.window(active, @due, %{queue | consumers: 0}, 16, 299)
    assert 16 == PublicationCredit.window(active, @due, queue, 16, 300)
    competing = put_in(active.publishing_links.q, 8)
    assert 1 == PublicationCredit.window(competing, @due, queue, 16, 299)
  end

  test "equal deadlines preserve first deferral order before newcomers" do
    a = %{credit_due: -1, credit_order: -2}
    b = %{credit_due: -1, credit_order: -1}
    c = %{credit_due: 0, credit_order: 1}
    newcomer = %{credit_due: nil, credit_order: nil}

    assert [^a, ^b, ^c, ^newcomer, nil] =
             Enum.sort_by([newcomer, c, b, nil, a], &PublicationCredit.priority/1)
  end

  test "grant sizes follow contention without revoking existing credit" do
    for {links, expected} <- [{1, 16}, {2, 4}, {3, 2}, {4, 2}, {8, 1}, {64, 1}] do
      state = %{@busy | publications: %{}, publishing_links: %{q: links}}
      queue = %{@queue | consumers: 4}
      assert expected == PublicationCredit.window(state, @due, queue, 16, 0)

      assert max(1, div(16, links)) ==
               PublicationCredit.window(state, @due, %{queue | consumers: 0}, 16, 0)

      assert 1 == PublicationCredit.window(state, @due, queue, 1, 0)
    end
  end

  @link %{
    phase: :active,
    role: :receiver,
    credit_order: nil,
    credit_blocked: false,
    busy: nil,
    publication_credit: 0,
    publishing: %{},
    receiving: false
  }
  @empty %{
    config: %{publication_budgets: %{session: 4, connection: 6}},
    session_slots: %{},
    connection_slots: %{},
    session_links: %{},
    connection_links: %{},
    publishing_links: %{},
    publications: %{},
    publisher_waiters: %{}
  }

  test "demand, clipping, incoming deliveries and retirements charge a slot exactly once" do
    key = {:c, 1, :a}
    track = &PublicationCredit.track(&1, key, :q, &2, &3)
    request = %{@link | publication_credit: 4, busy: make_ref()}
    grant = %{@link | publication_credit: 2}
    pending = %{@link | publication_credit: 1, publishing: %{tag: :received}}
    state = track.(@empty, nil, request)
    assert PublicationCredit.capacity(state, key) == 0
    state = track.(state, request, grant)
    assert PublicationCredit.capacity(state, key) == 2
    assert ^state = track.(state, grant, pending)

    assert %{publications: %{q: 2}, session_slots: %{{:c, 1} => 2}, connection_slots: %{c: 2}} =
             state

    ordinary = %{@link | receiving: true}
    state = track.(state, pending, ordinary)
    assert PublicationCredit.capacity(state, key) == 3
    assert @empty == track.(state, ordinary, nil)
    assert @empty == track.(@empty, nil, %{ordinary | phase: :accepting})
    assert @empty == track.(@empty, nil, %{pending | role: :sender})
  end

  test "older tickets reserve scarce slots across queues and skip saturated Sessions" do
    a = {:c, 1, :a}
    b = {:c, 2, :b}
    c = {:c, 2, :c}
    active = %{@link | publication_credit: 6}
    first = %{@link | credit_order: -2}
    second = %{@link | credit_order: -1}
    third = %{@link | credit_order: 0}

    state =
      put_in(@empty.config.publication_budgets, %{session: 6, connection: 8})
      |> PublicationCredit.track({:c, 1, :busy}, :q, nil, active)
      |> PublicationCredit.track(a, :q, nil, first)
      |> PublicationCredit.track(b, :other, nil, second)
      |> PublicationCredit.track(c, :third, nil, third)

    assert PublicationCredit.allowance(state, a, -2) == 0
    assert PublicationCredit.allowance(state, b, -1) == 2
    assert PublicationCredit.allowance(state, c, 0) == 1
    state = put_in(state.config.publication_budgets.connection, 7)
    assert PublicationCredit.allowance(state, c, 0) == 0
    blocked = %{second | credit_blocked: true}
    state = PublicationCredit.track(state, b, :other, second, blocked)
    assert PublicationCredit.allowance(state, c, 0) == 1

    result =
      state
      |> PublicationCredit.track(c, :third, third, nil)
      |> PublicationCredit.track(a, :q, first, nil)
      |> PublicationCredit.track(b, :other, blocked, nil)
      |> PublicationCredit.track({:c, 1, :busy}, :q, active, nil)

    assert result == put_in(@empty.config.publication_budgets, %{session: 6, connection: 7})
  end
end
