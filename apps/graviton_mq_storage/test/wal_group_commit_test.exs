defmodule GravitonMQ.Storage.WALGroupCommitTest do
  use ExUnit.Case, async: true
  @moduletag :tmp_dir
  @moduletag :capture_log

  alias GravitonMQ.Core.{CommitRef, NodeId}
  alias GravitonMQ.Queue.{Event, EventId}
  alias GravitonMQ.Storage.WAL

  setup %{tmp_dir: path} = context do
    Process.flag(:trap_exit, true)
    parent = self()
    control = :ets.new(:group_control, [:public])

    fault = fn stage, _detail ->
      case :ets.take(control, stage) do
        [{^stage, :hold}] ->
          send(parent, {:barrier, self()})

          receive do
            :release -> :ok
          after
            5_000 -> {:error, :timeout}
          end

        [{^stage, reason}] ->
          reason

        [] ->
          :ok
      end
    end

    opts = [
      path: path,
      stream_id: "group",
      mode: Map.get(context, :mode, :opaque),
      fault_injector: fault,
      on_event: fn event, measurements, metadata ->
        send(parent, {event, measurements, metadata})
      end
    ]

    {:ok, wal} = WAL.start_link(opts)
    on_exit(fn -> if Process.alive?(wal), do: WAL.close(wal) end)
    {:ok, wal: wal, opts: opts, control: control}
  end

  # Use ordered requests from a single sender while the owner is suspended.
  # Every request below is therefore ahead of the owner's self-sent flush marker.
  defp burst(wal, calls) do
    :ok = :sys.suspend(wal)

    try do
      Enum.map(calls, fn call -> :gen_server.send_request(wal, call) end)
    after
      :ok = :sys.resume(wal)
    end
  end

  defp commit(value), do: {:commit, :opaque, [{"snapshot", value}]}
  defp reply(request), do: :gen_server.receive_response(request, 5_000)

  test "waiters receive distinct positions only after a shared final directory sync", %{
    wal: wal,
    control: control,
    opts: opts
  } do
    :ets.insert(control, {:directory_sync, :hold})
    [first, second] = burst(wal, [commit("one"), commit("two")])
    assert_receive {:barrier, ^wal}, 2_000
    assert :timeout = :gen_server.wait_response(first, 0)
    assert :timeout = :gen_server.wait_response(second, 0)
    send(wal, :release)
    assert {:reply, {:ok, %CommitRef{position: 1, stream_id: "group"}}} = reply(first)
    assert {:reply, {:ok, %CommitRef{position: 2} = last}} = reply(second)

    assert_receive {:sync, %{requests: 2, records: 2, bytes: bytes, duration: duration},
                    %{mode: :opaque, status: :ok}}

    assert bytes > 0 and duration >= 0
    assert {:ok, ^last} = WAL.sync(wal, last)
    refute_receive {:sync, %{requests: 1}, _}, 0
    assert :ok = WAL.close(wal)

    {:ok, reopened} = WAL.start_link(opts)
    assert {:ok, ^last} = WAL.durable_through(reopened)

    assert {:ok, ["two", "one"]} =
             WAL.fold_records(reopened, :origin, [], fn _, _, data, acc ->
               {:cont, [data | acc]}
             end)

    :ok = WAL.close(reopened)
  end

  @tag mode: :events
  test "shared stats have one confirmed usage and duration, never an uncertain one",
       %{wal: wal, control: control} do
    event = %Event{
      id: EventId.new("id"),
      node_id: NodeId.new("group"),
      sequence: 1,
      type: "queued",
      data: %{}
    }

    sent = System.monotonic_time()
    first = {:commit, :events, [event], sent, :stats}
    middle = {:commit, :events, [%{event | sequence: 2}], sent}
    last = {:commit, :events, [%{event | sequence: 3}], sent, :stats}
    :ets.insert(control, {:directory_sync, :hold})
    [one, two, three] = burst(wal, [first, middle, last])
    assert_receive {:barrier, ^wal}, 2_000
    for id <- [one, two, three], do: assert(:timeout = :gen_server.wait_response(id, 0))
    send(wal, :release)

    assert {:reply, {:ok, %CommitRef{position: 1}, stats}} = reply(one)
    assert {:reply, {:ok, %CommitRef{position: 2}}} = reply(two)
    assert {:reply, {:ok, %CommitRef{position: 3}, ^stats}} = reply(three)
    assert_receive {:sync, %{requests: 3, duration: elapsed}, %{status: :ok}}
    assert stats.sync_us == System.convert_time_unit(elapsed, :native, :microsecond)
    assert WAL.usage(wal) == {:ok, Map.delete(stats, :sync_us)}

    :ets.insert(control, {:directory_sync, {:unknown, :lost}})

    for id <- burst(wal, [first, middle, last]) do
      assert {:reply, {:error, {:unknown_outcome, :directory_sync, :lost}}} = reply(id)
    end

    assert {:error, {:poisoned, _}} = WAL.commit_with_stats(wal, [event])
  end

  test "a public commit reports mailbox wait and all three sync barriers", %{wal: wal} do
    assert {:ok, %CommitRef{position: 1}} = WAL.commit_records(wal, [{"snapshot", "payload"}])

    assert_receive {:sync,
                    %{
                      requests: 1,
                      records: 1,
                      duration: total,
                      queue_duration: wait,
                      wal_sync_duration: log,
                      checkpoint_sync_duration: checkpoint,
                      directory_sync_duration: directory
                    }, %{status: :ok}}

    assert Enum.all?([wait, log, checkpoint, directory], &(is_integer(&1) and &1 >= 0))
    assert total >= log + checkpoint + directory
  end

  test "a validation error admits no prefix and the group is bounded", %{wal: wal} do
    calls = [commit("one"), commit(:invalid)] ++ List.duplicate(commit("more"), 64)
    [first, bad | rest] = burst(wal, calls)

    assert {:reply, {:ok, %CommitRef{position: 1}}} = reply(first)
    assert {:reply, {:error, :invalid_record}} = reply(bad)

    for {request, n} <- Enum.with_index(rest, 2) do
      assert {:reply, {:ok, %CommitRef{position: ^n}}} = reply(request)
    end

    assert_receive {:sync, %{requests: 64}, %{status: :ok}}
    assert_receive {:sync, %{requests: 1}, %{status: :ok}}
    assert {:error, :stream_mode} = WAL.commit(wal, [])
    assert {:ok, %CommitRef{position: 66}} = WAL.commit_records(wal, [{"snapshot", "last"}])
  end

  test "failed or uncertain barriers reject all grouped requests and poison the owner",
       %{wal: wal, control: control} do
    :ets.insert(control, {:directory_sync, {:unknown, :lost}})
    requests = burst(wal, [commit("first"), commit("second")])

    for request <- requests do
      assert {:reply, {:error, {:unknown_outcome, :directory_sync, :lost}}} = reply(request)
    end

    assert_receive {:sync, %{requests: 2}, %{status: :unknown_outcome}}
    assert {:error, {:poisoned, _}} = WAL.commit_records(wal, [{"snapshot", "no"}])
  end

  test "a different command is a durability barrier before compaction or close", %{wal: wal} do
    [write, compact, final, close] =
      burst(wal, [
        commit("value"),
        {:compact, :opaque, [{"snapshot", "base"}]},
        commit("next"),
        :close
      ])

    assert {:reply, {:ok, %CommitRef{position: 1}}} = reply(write)
    assert {:reply, {:ok, %CommitRef{position: 2}}} = reply(compact)
    assert {:reply, {:ok, %CommitRef{position: 3}}} = reply(final)
    assert {:reply, :ok} = reply(close)
  end
end
