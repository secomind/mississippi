# Copyright 2024 SECO Mind Srl
# SPDX-License-Identifier: Apache-2.0

defmodule Mississippi.Consumer.DataUpdater.Test do
  use ExUnit.Case, async: false

  import Hammox

  alias Horde.DynamicSupervisor
  alias Horde.Registry
  alias Mississippi.Consumer.DataUpdater
  alias Mississippi.Consumer.DataUpdater.State
  alias Mississippi.Consumer.MessageTracker
  alias Mississippi.Consumer.Test.Placeholder
  alias Mississippi.DataUpdater.Helpers

  require Mimic

  @moduletag :unit

  setup_all do
    start_supervised!({Registry, [keys: :unique, name: DataUpdater.Registry]})

    start_supervised(
      {DynamicSupervisor,
       strategy: :one_for_one,
       name: DataUpdater.Supervisor,
       members: :auto,
       extra_arguments: [message_handler: MockMessageHandler]}
    )

    :ok
  end

  setup {Mimic, :verify_on_exit!}

  doctest Mississippi.Consumer.DataUpdater

  describe "DataUpdater works as an Orleans grain:" do
    setup :setup_mock_message_handler
    setup :create_sharding_key
    setup :setup_data_updater

    @tag :data_updater_orleans
    test "a process is successfully started with a given sharding key", %{
      sharding_key: sharding_key,
      data_updater: data_updater
    } do
      du_processes =
        Registry.select(DataUpdater.Registry, [{{:"$1", :"$2", :_}, [], [{{:"$1", :"$2"}}]}])

      assert {{:sharding_key, sharding_key}, data_updater} in du_processes
    end

    @tag :data_updater_orleans
    test "a process is not duplicated when using the same sharding key", %{
      sharding_key: sharding_key,
      data_updater: data_updater
    } do
      du_processes =
        Registry.select(DataUpdater.Registry, [{{:"$1", :"$2", :_}, [], [{{:"$1", :"$2"}}]}])

      assert {{:sharding_key, sharding_key}, data_updater} in du_processes

      {:ok, ^data_updater} = DataUpdater.get_data_updater_process(sharding_key)
      assert {{:sharding_key, sharding_key}, data_updater} in du_processes
    end

    @tag :data_updater_orleans
    test "a registered process is returned without starting a new one", %{
      sharding_key: sharding_key,
      data_updater: data_updater
    } do
      du_supervisor = Process.whereis(DataUpdater.Supervisor)
      :erlang.trace(du_supervisor, true, [:receive])

      {:ok, ^data_updater} = DataUpdater.get_data_updater_process(sharding_key)
      refute_receive {:trace, ^du_supervisor, :receive, {:"$gen_call", _, {:start_child, _}}}
    end

    @tag :data_updater_orleans
    test "a not yet registered process is started via the supervisor" do
      sharding_key = "sharding_#{System.unique_integer()}"

      du_supervisor = Process.whereis(DataUpdater.Supervisor)
      :erlang.trace(du_supervisor, true, [:receive])

      {:ok, pid} = DataUpdater.get_data_updater_process(sharding_key)

      assert_receive {:trace, ^du_supervisor, :receive, {:"$gen_call", _, {:start_child, _}}}
      assert Process.alive?(pid)
    end

    @tag :data_updater_orleans
    test "a process is spawned again if requested after termination", %{
      sharding_key: sharding_key,
      data_updater: data_updater
    } do
      du_processes =
        Registry.select(DataUpdater.Registry, [{{:"$1", :"$2", :_}, [], [{{:"$1", :"$2"}}]}])

      assert {{:sharding_key, sharding_key}, data_updater} in du_processes

      DynamicSupervisor.terminate_child(DataUpdater.Supervisor, data_updater)

      {:ok, second_pid} = DataUpdater.get_data_updater_process(sharding_key)
      assert data_updater != second_pid

      du_processes =
        Registry.select(DataUpdater.Registry, [{{:"$1", :"$2", :_}, [], [{{:"$1", :"$2"}}]}])

      assert {{:sharding_key, sharding_key}, second_pid} in du_processes
      refute {{:sharding_key, sharding_key}, data_updater} in du_processes
    end
  end

  describe "DataUpdater handles messages:" do
    setup :setup_mock_message_handler
    setup :create_sharding_key
    setup :create_message
    setup :setup_mock_message_tracker
    setup :add_on_exit
    setup :setup_data_updater

    @tag :data_updater_message_handling
    test "acking when ok", %{
      message: message,
      message_tracker: message_tracker,
      data_updater: data_updater
    } do
      expect(MockMessageHandler, :handle_message, fn _, _, _, _, state -> {:ack, :ok, state} end)
      Mimic.expect(MessageTracker, :get_message_tracker, 1, fn _ -> {:ok, message_tracker} end)

      DataUpdater.handle_message(data_updater, message)

      assert_receive {:trace, ^message_tracker, :receive, {_, {_, _}, {:ack_delivery, ^message}}}
    end

    @tag :data_updater_message_handling
    test "rejecting when error", %{
      message: message,
      message_tracker: message_tracker,
      data_updater: data_updater
    } do
      expect(MockMessageHandler, :handle_message, fn _, _, _, _, state ->
        {:discard, :aaaa, state}
      end)

      Mimic.expect(MessageTracker, :get_message_tracker, 1, fn _ -> {:ok, message_tracker} end)

      DataUpdater.handle_message(data_updater, message)

      assert_receive {:trace, ^message_tracker, :receive, {_, {_, _}, {:reject, ^message}}}
    end

    @tag :data_updater_message_handling
    test "terminating when requested", %{
      message: message,
      message_tracker: message_tracker,
      data_updater: data_updater
    } do
      Process.flag(:trap_exit, true)

      expect(MockMessageHandler, :handle_message, fn _, _, _, _, state ->
        {:stop, :some_reason, :ack, state}
      end)

      expect(MockMessageHandler, :terminate, fn _, _ -> :ok end)

      ref = Process.monitor(data_updater)
      Mimic.expect(MessageTracker, :get_message_tracker, 1, fn _ -> {:ok, message_tracker} end)

      DataUpdater.handle_message(data_updater, message)

      assert_receive {:DOWN, ^ref, :process, ^data_updater, {:shutdown, :requested}}
      refute Process.alive?(data_updater)
    end
  end

  describe "DataUpdater handles signals:" do
    setup :setup_mock_message_handler
    setup :create_sharding_key
    setup :create_signal
    setup :add_signal_expectations
    setup :setup_data_updater

    @tag :data_updater_signal_handling
    test "updating the handler state", %{
      data_updater: data_updater,
      signal: signal
    } do
      assert %State{handler_state: %{signals: []}} = :sys.get_state(data_updater)

      DataUpdater.handle_signal(data_updater, signal)

      assert %State{handler_state: %{signals: [^signal]}} = :sys.get_state(data_updater)
    end
  end

  describe "DataUpdater handles info messages:" do
    setup :setup_mock_message_handler
    setup :create_sharding_key

    @tag :data_updater_info_handling
    test "updating the handler state when handle_info/2 returns {:noreply, new_state}", %{
      sharding_key: sharding_key
    } do
      info_msg = {:custom_event, System.unique_integer()}
      test_pid = self()

      expect(MockMessageHandler, :init, fn ^sharding_key ->
        {:ok, %{events: []}}
      end)

      expect(MockMessageHandler, :handle_info, fn ^info_msg, %{events: events} ->
        send(test_pid, :info_handled)
        {:noreply, %{events: [info_msg | events]}}
      end)

      data_updater = Helpers.setup_data_updater!(sharding_key)
      send(data_updater, info_msg)

      assert_receive :info_handled
      assert %State{handler_state: %{events: [^info_msg]}} = :sys.get_state(data_updater)
    end

    @tag :data_updater_info_handling
    test "chaining handle_continue/2 when handle_info/2 returns {:continue, arg}", %{
      sharding_key: sharding_key
    } do
      info_msg = {:event_with_continue, System.unique_integer()}
      continue_arg = {:deferred_work, System.unique_integer()}
      test_pid = self()

      expect(MockMessageHandler, :init, fn ^sharding_key ->
        {:ok, %{step: :initial}}
      end)

      expect(MockMessageHandler, :handle_info, fn ^info_msg, %{step: :initial} ->
        {:noreply, %{step: :after_info}, {:continue, continue_arg}}
      end)

      expect(MockMessageHandler, :handle_continue, fn ^continue_arg, %{step: :after_info} ->
        send(test_pid, :continue_handled)
        {:ok, %{step: :completed}}
      end)

      data_updater = Helpers.setup_data_updater!(sharding_key)
      send(data_updater, info_msg)

      assert_receive :continue_handled
      assert %State{handler_state: %{step: :completed}} = :sys.get_state(data_updater)
    end

    @tag :data_updater_info_handling
    test "updating the handler state when handle_info/2 returns {:noreply, new_state, :hibernate}",
         %{
           sharding_key: sharding_key
         } do
      info_msg = {:hibernate_event, System.unique_integer()}
      test_pid = self()

      expect(MockMessageHandler, :init, fn ^sharding_key ->
        {:ok, %{hibernated: false}}
      end)

      expect(MockMessageHandler, :handle_info, fn ^info_msg, %{hibernated: false} ->
        send(test_pid, :info_handled)
        {:noreply, %{hibernated: true}, :hibernate}
      end)

      data_updater = Helpers.setup_data_updater!(sharding_key)
      send(data_updater, info_msg)

      assert_receive :info_handled
      assert %State{handler_state: %{hibernated: true}} = :sys.get_state(data_updater)
    end

    @tag :data_updater_info_handling
    test "terminating when handle_info/2 returns {:stop, reason, new_state}", %{
      sharding_key: sharding_key
    } do
      Process.flag(:trap_exit, true)
      info_msg = {:stop_event, System.unique_integer()}
      stop_reason = {:shutdown, :stop_from_info}

      expect(MockMessageHandler, :init, fn ^sharding_key ->
        {:ok, %{stopped: false}}
      end)

      expect(MockMessageHandler, :handle_info, fn ^info_msg, %{stopped: false} ->
        {:stop, stop_reason, %{stopped: true}}
      end)

      expect(MockMessageHandler, :terminate, fn ^stop_reason, %{stopped: true} ->
        :ok
      end)

      data_updater = Helpers.setup_data_updater!(sharding_key)
      ref = Process.monitor(data_updater)
      send(data_updater, info_msg)

      assert_receive {:DOWN, ^ref, :process, ^data_updater, ^stop_reason}
      refute Process.alive?(data_updater)
    end
  end

  defp setup_mock_message_handler(_context) do
    stub(MockMessageHandler, :init, fn _key -> {:ok, []} end)

    Hammox.set_mox_global()
  end

  defp create_sharding_key(context) do
    Map.put(context, :sharding_key, "sharding_#{System.unique_integer()}")
  end

  defp create_message(context) do
    %{sharding_key: sharding_key} = context
    message = message_fixture(sharding_key)

    Map.put(context, :message, message)
  end

  defp create_signal(context) do
    signal = System.unique_integer([])

    Map.put(context, :signal, signal)
  end

  defp add_on_exit(context) do
    if context[:message_tracker] do
      on_exit(fn -> Process.exit(context.message_tracker, :kill) end)
    end

    context
  end

  defp add_signal_expectations(_context) do
    expect(MockMessageHandler, :init, fn _sharding_key ->
      {:ok, %{signals: []}}
    end)

    expect(MockMessageHandler, :handle_signal, fn signal, _state ->
      {:ok, %{signals: [signal]}}
    end)

    :ok
  end

  defp setup_mock_message_tracker(context) do
    {:ok, message_tracker} = GenServer.start(Placeholder, [])

    :erlang.trace(message_tracker, true, [:receive])
    Map.put(context, :message_tracker, message_tracker)
  end

  defp setup_data_updater(context) do
    %{sharding_key: sharding_key} = context
    data_updater = Helpers.setup_data_updater!(sharding_key)
    %{data_updater: data_updater}
  end

  defp message_fixture(sharding_key) do
    %Mississippi.Consumer.Message{
      payload: "payload_#{System.unique_integer()}",
      headers: %{"sharding_key" => :erlang.term_to_binary(sharding_key)},
      timestamp: DateTime.utc_now(),
      meta: %{
        message_id: "#{System.unique_integer()}",
        delivery_tag: System.unique_integer()
      }
    }
  end
end
