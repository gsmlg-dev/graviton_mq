defmodule GravitonMQ.Runtime.AMQP10.GroupPolicy do
  @moduledoc false

  # The timer is one millisecond. A loaded queue can amortize it across
  # several records even on a volume near that cost per sync. Require a
  # longer streak and actual ready work before delaying that first flush.
  @slow_us 4_000
  @busy_us 800

  def sample({slow, busy}, %{stats: %{sync_us: us}}) when is_integer(us) and us >= @busy_us do
    {if(us >= @slow_us, do: min(slow + 1, 2), else: 0), min(busy + 1, 4)}
  end

  def sample(_, _), do: {0, 0}

  def adaptive?({slow, busy}, consumers, machine) do
    consumers >= 2 and
      ((slow == 2 and machine.message_count >= 2) or (busy == 4 and machine.ready_count >= 2))
  end
end
