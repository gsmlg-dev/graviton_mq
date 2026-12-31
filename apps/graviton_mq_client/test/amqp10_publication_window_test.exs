defmodule GravitonMQ.Client.AMQP10.PublicationWindowTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Client.AMQP10.PublicationWindow, as: Window
  alias GravitonMQ.AMQP10.{SessionState, SessionEngine}
  alias GravitonMQ.AMQP10.Outcome.Accepted

  @key {1, :sender}

  defp t(us), do: System.convert_time_unit(us, :microsecond, :native)

  defp state(window, credit, frames, k) do
    session = %SessionState{
      id: 1,
      options: %{max_writes: 64},
      phase: :active,
      remote_next_incoming_id: 0xFFFF_FFFF,
      next_outgoing_id: 1,
      outgoing_window: 64,
      remote_incoming_window: frames + 2,
      links_by_identity: %{sender: %{role: :sender, phase: :attached, credit: credit}}
    }

    endpoint = %{
      phase: :active,
      session_controls: %{1 => %{phase: :active}},
      connection: %{sessions_by_identity: %{1 => session}},
      options: %{
        max_write_bytes: 1024,
        control_reserve_bytes: 10,
        max_write_frames: 8,
        control_reserve_frames: 1
      },
      writes: %{},
      write_bytes: 0
    }

    %{window: window, endpoint: endpoint, config: %{publication_window: {:adaptive, k}}}
  end

  defp sent(window, ref, at) do
    window |> Window.admit(@key, ref, t(at), t(at)) |> Window.transfer(ref, t(at))
  end

  test "adaptive starts respect wrapped serials, writer reservations and the absolute limit" do
    window = sent(%Window{}, :first, 1)

    for {credit, frames, k, expected} <- [
          {20, 20, 16, 8},
          {20, 1, 16, 2},
          {1, 20, 16, 2},
          {20, 20, 3, 3},
          {0, 2, 4, 1},
          {2, 0, 4, 1}
        ] do
      state = state(window, credit, frames, k)

      assert {:ok, %{window: ^expected, session_frames: ^frames}} =
               Window.status(state, @key, t(2))

      assert Window.full?(state, @key, t(2)) == (expected == 1)
    end

    state = state(window, 3, 2, 4)
    session = state.endpoint.connection.sessions_by_identity[1]
    assert SessionEngine.outgoing_frames(%{session | remote_incoming_window: 1}) == 0
  end

  test "recent Accepted pace bridges only one credit gap and expires, a failure resets pace" do
    window = %Window{} |> sent(:a, 1) |> sent(:b, 2) |> sent(:c, 3)
    {window, _} = Window.finish(window, :b, {:ok, %Accepted{}}, t(30))
    assert Window.full?(state(window, 0, 2, 4), @key, t(40))
    {window, _} = Window.finish(window, :a, {:ok, %Accepted{}}, t(130))
    fast = state(window, 0, 2, 4)
    assert {:ok, %{window: 2, completion_interval_us: 100}} = Window.status(fast, @key, t(131))
    refute Window.full?(fast, @key, t(131))
    assert Window.full?(fast, @key, t(10_131))
    assert Window.full?(state(window, 0, 0, 4), @key, t(131))
    queued = Window.admit(window, @key, :d, t(132), t(132))
    assert Window.full?(state(queued, 0, 2, 4), @key, t(133))
    {slow, _} = Window.finish(queued, :c, {:ok, %Accepted{}}, t(100_130))

    assert {:ok, %{window: 1, completion_interval_us: 12_587}} =
             Window.status(state(slow, 0, 2, 4), @key, t(100_131))

    {failed, {_, %{outcome: :unknown}}} = Window.finish(queued, :c, {:unknown, :closed}, t(134))

    assert {:ok, %{window: 1, completion_interval_us: nil}} =
             Window.status(state(failed, 0, 2, 4), @key, t(135))
  end

  test "head timeout promotes the FIFO successor and duplicate effects produce no second sample" do
    endpoint = state(%Window{}, 0, 1, 4).endpoint

    window =
      %Window{}
      |> Window.admit(@key, :a, 1, 2)
      |> Window.refresh(endpoint, 3)
      |> Window.admit(@key, :b, 4, 6)

    {window, {m, _}} = Window.finish(window, :a, {:error, :timeout}, 20)
    assert m.credit_duration == 17 and m.writer_duration == 1 and m.settlement_duration == 0

    window =
      window |> Window.refresh(endpoint, 22) |> Window.transfer(:b, 40) |> Window.transfer(:b, 42)

    {window, {m, _}} = Window.finish(window, :b, {:ok, %Accepted{}}, 43)
    assert m.fifo_duration == 14 and m.credit_duration == 18 and m.writer_duration == 2
    assert m.admission_duration == 2 and m.queue_duration == 34 and m.settlement_duration == 3
    assert {^window, nil} = Window.finish(window, :b, {:ok, %Accepted{}}, 45)
    assert Window.forget(window, {:session, 1, {:detached, :sender, nil}}) == %Window{}
    assert Window.forget(window, {:session_ended, 1, nil}) == %Window{}
  end
end
