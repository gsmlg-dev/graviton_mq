defmodule GravitonMQ.Runtime.AMQP10.PublicationCreditTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Runtime.AMQP10.PublicationCredit

  @busy %{
    config: %{profile: :local_durable},
    publications: %{q: 8},
    consumer_progress: %{q: 500},
    next_grant: %{}
  }
  @due %{queue: :q, credit_due: 0}
  @queue %{consumers: 1, ready: 0}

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
    assert :grant = PublicationCredit.decide(state, @due, %{consumers: 0, ready: 100}, 1)
  end

  test "available slots need a low backlog, idle and memory queues keep their existing fallback" do
    waiting = %{@due | credit_due: nil}
    state = put_in(@busy.publications.q, 7)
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
end
