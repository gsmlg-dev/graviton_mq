defmodule GravitonMQ.MQTT.Codec.LegacyOperationalTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.MQTT.Codec.Packet

  test "level 4 operational vectors round-trip exactly, including payload starting with zero" do
    for bytes <- [
          <<0x30, 5, 0, 1, "t", 0, 1>>,
          <<0x32, 6, 0, 1, "t", 0, 1, "p">>,
          <<0x3D, 6, 0, 1, "t", 0, 1, "p">>,
          <<0x40, 2, 0, 1>>,
          <<0x50, 2, 0, 1>>,
          <<0x62, 2, 0, 1>>,
          <<0x70, 2, 0, 1>>,
          <<0x82, 6, 0, 1, 0, 1, "t", 2>>,
          <<0x90, 6, 0, 1, 0, 1, 2, 128>>,
          <<0xA2, 5, 0, 1, 0, 1, "t">>,
          <<0xB0, 2, 0, 1>>,
          <<0xC0, 0>>,
          <<0xD0, 0>>,
          <<0xE0, 0>>
        ] do
      assert {:ok, %{version: :v3_1_1} = packet, "tail"} = Packet.decode(bytes <> "tail", :v3_1_1)
      assert {:ok, ^bytes} = Packet.encode(packet)
      assert {:error, _} = Packet.decode(bytes, :auto)

      for i <- 0..(byte_size(bytes) - 1) do
        assert {:more, _} = Packet.decode(binary_part(bytes, 0, i), :v3_1_1)
      end
    end
  end

  test "v5-only reason tails, subscription flags and properties stay off the 3.1.1 wire" do
    for bytes <- [
          <<0x40, 3, 0, 1, 0>>,
          <<0x62, 3, 0, 1, 0>>,
          <<0xE0, 1, 0>>,
          <<0x82, 6, 0, 1, 0, 1, "t", 4>>,
          <<0x90, 3, 0, 1, 0x87>>,
          <<0xB0, 3, 0, 1, 0>>
        ] do
      assert {:error, _} = Packet.decode(bytes, :v3_1_1)
    end

    assert {:ok, publish, ""} = Packet.decode(<<0x30, 3, 0, 1, "a">>, :v3_1_1)
    assert {:error, _} = Packet.encode(%{publish | properties: [content_type: "text"]})
  end
end
