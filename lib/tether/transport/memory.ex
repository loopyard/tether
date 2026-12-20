defmodule Tether.Transport.Memory do
  @moduledoc false
  # A socket made of processes, for two peers in one BEAM.
  #
  # It is for tests, and for two parts of one application that talk as two
  # peers inside one BEAM. It is no link between machines: use
  # `:tls`, or `:local` between programs on one machine.
  #
  # It behaves like a `:gen_tcp` socket with `packet: 4`: whole frames,
  # `active: :once`, a frame cap (`packet_size`), an owner that can hand it
  # on, and a close the other end hears about. It is not one: nothing leaves
  # the BEAM, and nothing keeps one process from another. Both ends trust
  # the BEAM they share. That is the point: every layer above the socket
  # (the handshake, the codec, the handler) runs as it would
  # over a network, with nothing in between to fail or to wait on.
  #
  # As over TCP, a send waits while the other end holds more than a
  # megabyte unread, and past `send_timeout:` the socket closes; the frame
  # cap applies when a frame is read; a connect or accept that times out
  # is taken back, so neither side is left holding a connection the other
  # gave up on.
  #
  # Each end of a connection is a process. It is linked to nothing, and
  # goes when its owner does, when it is closed, or when the other end goes.
  # Frames are copied as binaries, so a peer gets bytes, never a term the
  # other side built.
  #
  # A listener is found by an address, any term, in `Tether.Memory`
  # (a `Registry` Tether starts).

  use GenServer

  @typedoc "Where a `:memory` listener is found: any term."
  @type address :: term()
  @typedoc "One end of a connection: a process."
  @type socket :: pid()
  @typedoc "A listener: a process."
  @type listen :: pid()

  alias Tether.Transport.Options

  @registry Tether.Memory

  defmodule Listen do
    @moduledoc false
    # Dialers and acceptors wait here, each as {pid, ref, monitor, opts},
    # until there is one of each. One that goes, or gives up, while it
    # waits is taken out, so it is never paired.
    use GenServer

    alias Tether.Transport.Memory

    def init({address, owner, backlog, send_timeout}) do
      case register(address, owner, 200) do
        {:ok, _} ->
          # Linked as well as monitored: killed with its owner at once, not
          # after every dial queued ahead of the owner's DOWN.
          Process.link(owner)

          {:ok,
           %{
             address: address,
             owner: Process.monitor(owner),
             backlog: backlog,
             send_timeout: send_timeout,
             dialers: :queue.new(),
             acceptors: :queue.new()
           }}

        {:error, {:already_registered, _}} ->
          {:stop, :eaddrinuse}
      end
    end

    # A listener that just died may still hold its address for a moment,
    # until the Registry hears; one restarted at once waits for that.
    # Its owner is kept with it: a listener killed outright takes its
    # Listen process with it a moment later, and until then the address
    # looks held by a live one.
    defp register(address, owner, tries) do
      case Registry.register(Tether.Memory, address, owner) do
        {:error, {:already_registered, pid}} = taken ->
          cond do
            tries <= 0 or (Process.alive?(pid) and holder_alive?(address, pid)) ->
              taken

            true ->
              # Wait for it to be gone, not for a time: a busy machine can
              # take a while to get round to a process that is dying.
              ref = Process.monitor(pid)

              receive do
                {:DOWN, ^ref, :process, _, _} -> :ok
              after
                30_000 -> Process.demonitor(ref, [:flush])
              end

              # The Registry hears of it a moment after.
              Process.sleep(1)
              register(address, owner, tries - 1)
          end

        ok ->
          ok
      end
    end

    defp holder_alive?(address, pid) do
      case Registry.lookup(Tether.Memory, address) do
        [{^pid, owner}] when is_pid(owner) -> Process.alive?(owner)
        # Gone since it was found there a moment ago: no one holds it now.
        [] -> false
        _ -> true
      end
    end

    def handle_call(:address, _from, s), do: {:reply, {:ok, s.address}, s}

    # A dialer or acceptor that gave up: if it still waits, it waits no
    # more. If it was paired already, its answer is in its mailbox, and it
    # closes the end it was given.
    def handle_call({:cancel, ref}, _from, s) do
      {:reply, :ok, %{s | dialers: drop(s.dialers, ref), acceptors: drop(s.acceptors, ref)}}
    end

    def handle_info({{:dial, opts}, pid, ref}, s) do
      if :queue.len(s.dialers) >= s.backlog do
        Kernel.send(pid, {ref, {:error, :econnrefused}})
        {:noreply, s}
      else
        pair(%{s | dialers: :queue.in(waiting(pid, ref, opts), s.dialers)})
      end
    end

    def handle_info({{:accept, size}, pid, ref}, s) do
      opts = %{size: size, send_timeout: s.send_timeout}
      pair(%{s | acceptors: :queue.in(waiting(pid, ref, opts), s.acceptors)})
    end

    def handle_info({:DOWN, ref, _, _, _}, %{owner: ref} = s), do: {:stop, :normal, s}

    def handle_info({:DOWN, mon, _, _, _}, s) do
      gone = fn {_, _, m, _} -> m != mon end

      {:noreply,
       %{s | dialers: :queue.filter(gone, s.dialers), acceptors: :queue.filter(gone, s.acceptors)}}
    end

    def handle_info(_, s), do: {:noreply, s}

    defp waiting(pid, ref, opts), do: {pid, ref, Process.monitor(pid), opts}

    defp drop(queue, ref) do
      :queue.filter(
        fn
          {_, ^ref, mon, _} ->
            Process.demonitor(mon, [:flush])
            false

          _ ->
            true
        end,
        queue
      )
    end

    # A dialer and an acceptor, both waiting: give each an end. If either
    # went in the meantime, the other waits on for the next.
    defp pair(s) do
      with {{:value, d}, dialers} <- :queue.out(s.dialers),
           {{:value, a}, acceptors} <- :queue.out(s.acceptors) do
        s = %{s | dialers: dialers, acceptors: acceptors}

        case ends(d, a) do
          {:ok, de, ae} ->
            for {pid, ref, mon, _} <- [d, a] do
              Process.demonitor(mon, [:flush])
              Kernel.send(pid, {ref, {:ok, if(pid == elem(d, 0), do: de, else: ae)}})
            end

            pair(s)

          :error ->
            pair(%{
              s
              | dialers: requeue(d, s.dialers),
                acceptors: requeue(a, s.acceptors)
            })
        end
      else
        _ -> {:noreply, s}
      end
    end

    defp requeue({pid, _, _, _} = w, queue) do
      if Process.alive?(pid), do: :queue.in_r(w, queue), else: queue
    end

    defp ends({dpid, _, _, dopts}, {apid, _, _, aopts}) do
      {:ok, de} = GenServer.start(Memory, {dpid, dopts})
      {:ok, ae} = GenServer.start(Memory, {apid, aopts})

      with :ok <- Memory.wire(de, ae),
           :ok <- Memory.wire(ae, de) do
        {:ok, de, ae}
      else
        _ ->
          Memory.close(de)
          Memory.close(ae)
          :error
      end
    end

    def terminate(_, s) do
      for {pid, ref, _, _} <- :queue.to_list(s.dialers),
          do: Kernel.send(pid, {ref, {:error, :econnrefused}})

      for {pid, ref, _, _} <- :queue.to_list(s.acceptors),
          do: Kernel.send(pid, {ref, {:error, :closed}})

      :ok
    end
  end

  # ---- the gen_tcp-shaped calls Tether.Transport makes ----

  # What waits unread in an end before a sender is made to wait: about
  # what a kernel buffers for a TCP socket.
  @buffer 1_048_576

  @doc "Listen at `address`. The listener goes when the calling process does."
  @spec listen(address(), keyword()) :: {:ok, listen()} | {:error, term()}
  def listen(address, opts) do
    backlog = Keyword.fetch!(Options.backlog(opts), :backlog)

    case GenServer.start(Listen, {address, self(), backlog, send_timeout(opts)}) do
      {:ok, pid} -> {:ok, pid}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc "Dial `address`."
  @spec connect(address(), keyword(), timeout()) ::
          {:ok, socket()} | {:error, :econnrefused | :timeout}
  def connect(address, opts, timeout) do
    case Registry.lookup(@registry, address) do
      [{listen, _}] ->
        request = {:dial, %{size: size(opts), send_timeout: send_timeout(opts)}}
        ask(listen, request, timeout, :econnrefused)

      [] ->
        {:error, :econnrefused}
    end
  end

  @doc "Wait for the next dialer. `size` is the frame cap of the end returned."
  @spec accept(listen(), pos_integer(), timeout()) ::
          {:ok, socket()} | {:error, :closed | :timeout}
  def accept(listen, size, timeout), do: ask(listen, {:accept, size}, timeout, :closed)

  # Wait for the listener to pair this caller. On a timeout the request is
  # taken back; an end it was given just before is closed, so neither side
  # is left holding a connection the other gave up on.
  defp ask(listen, request, timeout, gone) do
    ref = Process.monitor(listen)
    Kernel.send(listen, {request, self(), ref})

    receive do
      {^ref, result} ->
        Process.demonitor(ref, [:flush])
        result

      {:DOWN, ^ref, _, _, _} ->
        {:error, gone}
    after
      timeout ->
        safe_call(listen, {:cancel, ref}, 5_000, gone)
        Process.demonitor(ref, [:flush])

        receive do
          {^ref, {:ok, socket}} -> close(socket)
          {^ref, _} -> :ok
        after
          0 -> :ok
        end

        {:error, :timeout}
    end
  end

  @spec address(listen()) :: {:ok, address()} | {:error, :closed | :timeout}
  def address(listen), do: safe_call(listen, :address, 5_000, :closed)

  @spec close_listen(listen()) :: :ok
  def close_listen(listen) do
    GenServer.stop(listen, :normal)
    :ok
  catch
    :exit, _ -> :ok
  end

  @doc false
  @spec wire(socket(), socket()) :: :ok | {:error, :closed | :timeout}
  def wire(socket, other), do: safe_call(socket, {:other, other}, 5_000, :closed)

  @doc """
  Send a frame. It waits, as a TCP send does, while the other end holds
  more than a megabyte unread; past `send_timeout` the socket is closed
  and the send is `{:error, :timeout}`.
  """
  @spec send(socket(), iodata()) :: :ok | {:error, :closed | :timeout}
  def send(socket, data) do
    frame = IO.iodata_to_binary(data)

    with {:ok, other, timeout} <- safe_call(socket, :sending, 5_000, :closed) do
      case safe_call(other, {:frame, frame}, timeout, :closed) do
        {:error, :timeout} = error ->
          close(socket)
          error

        result ->
          result
      end
    end
  end

  @spec recv(socket(), timeout()) :: {:ok, binary()} | {:error, :closed | :timeout | :emsgsize}
  def recv(socket, timeout), do: safe_call(socket, {:recv, timeout}, :infinity, :closed)
  @spec setopts(socket(), keyword()) :: :ok | {:error, :closed | :timeout}
  def setopts(socket, opts), do: safe_call(socket, {:setopts, opts}, 5_000, :closed)

  @doc """
  Hand the socket to `pid`. As with `:gen_tcp`, what it already delivered
  to the old owner, still unread there, goes to the new one.
  """
  @spec controlling_process(socket(), pid()) :: :ok | {:error, :closed | :timeout | :not_owner}
  def controlling_process(socket, pid) do
    with :ok <- safe_call(socket, {:give, self(), pid}, 5_000, :closed) do
      move(socket, pid)
    end
  end

  defp move(socket, pid) do
    receive do
      {:tether_memory, ^socket, _} = message -> move(socket, pid, message)
      {:tether_memory_closed, ^socket} = message -> move(socket, pid, message)
      {:tether_memory_error, ^socket, _} = message -> move(socket, pid, message)
    after
      0 -> :ok
    end
  end

  defp move(socket, pid, message) do
    Kernel.send(pid, message)
    move(socket, pid)
  end

  @spec close(socket()) :: :ok
  def close(socket) do
    if Process.alive?(socket), do: GenServer.stop(socket, :normal)
    :ok
  catch
    :exit, _ -> :ok
  end

  defp safe_call(pid, message, timeout, gone) do
    GenServer.call(pid, message, timeout)
  catch
    :exit, {:timeout, _} -> {:error, :timeout}
    :exit, _ -> {:error, gone}
  end

  defp size(opts), do: Keyword.get(opts, :packet_size, Options.default(:max_frame_bytes))

  defp send_timeout(opts), do: Keyword.fetch!(Options.writes(opts), :send_timeout)

  # ---- one end of a connection ----

  @impl true
  def init({owner, opts}) do
    {:ok,
     %{
       owner: owner,
       watch: Process.monitor(owner),
       other: nil,
       frames: :queue.new(),
       bytes: 0,
       writers: :queue.new(),
       active: false,
       size: opts.size,
       send_timeout: opts.send_timeout,
       waiting: nil,
       timer: nil,
       ended: nil
     }}
  end

  @impl true
  def handle_call({:other, pid}, _from, s) do
    Process.monitor(pid)
    {:reply, :ok, %{s | other: pid}}
  end

  def handle_call(:sending, _from, %{ended: ended} = s) when ended != nil,
    do: {:reply, {:error, :closed}, s}

  def handle_call(:sending, _from, s), do: {:reply, {:ok, s.other, s.send_timeout}, s}

  # A frame from the other end. After this end has failed, nothing more is
  # taken in. The frame cap is applied as a frame is read, as gen_tcp
  # does, so a cap raised before then lets it through. Past a megabyte
  # unread, the sender waits for the reader.
  def handle_call({:frame, _}, _from, %{ended: ended} = s) when ended != nil,
    do: {:reply, {:error, :closed}, s}

  def handle_call({:frame, frame}, from, s) do
    s = %{s | frames: :queue.in(frame, s.frames), bytes: s.bytes + byte_size(frame)}

    if s.bytes <= @buffer do
      GenServer.reply(from, :ok)
      deliver(s)
    else
      deliver(%{s | writers: :queue.in(from, s.writers)})
    end
  end

  def handle_call({:recv, timeout}, from, s) do
    timer =
      if timeout == :infinity, do: nil, else: Process.send_after(self(), :recv_timeout, timeout)

    deliver(%{s | waiting: from, timer: timer})
  end

  def handle_call({:setopts, opts}, from, s) do
    GenServer.reply(from, :ok)

    deliver(%{
      s
      | active: Keyword.get(opts, :active, s.active),
        size: Keyword.get(opts, :packet_size, s.size)
    })
  end

  def handle_call({:give, from, to}, _from, %{owner: from} = s) do
    Process.demonitor(s.watch, [:flush])
    {:reply, :ok, %{s | owner: to, watch: Process.monitor(to)}}
  end

  def handle_call({:give, _, _}, _from, s), do: {:reply, {:error, :not_owner}, s}

  @impl true
  def handle_info(:recv_timeout, %{waiting: from} = s) when from != nil do
    GenServer.reply(from, {:error, :timeout})
    {:noreply, %{s | waiting: nil, timer: nil}}
  end

  def handle_info({:DOWN, ref, _, _, _}, %{watch: ref} = s), do: {:stop, :normal, s}
  def handle_info({:DOWN, _, _, pid, _}, %{other: pid} = s), do: deliver(%{s | ended: :closed})
  def handle_info(_, s), do: {:noreply, s}

  # Hand over what's waiting: to a recv, or to the owner if it asked for
  # one frame. Frames already here go before the close that followed them.
  defp deliver(s) do
    cond do
      (s.waiting != nil or s.active == :once) and s.ended == nil and too_big?(s) ->
        # As gen_tcp: a frame over the cap ends the connection.
        Enum.each(:queue.to_list(s.writers), &GenServer.reply(&1, {:error, :closed}))

        deliver(%{
          s
          | frames: :queue.new(),
            bytes: 0,
            writers: :queue.new(),
            ended: {:error, :emsgsize}
        })

      s.waiting != nil and not :queue.is_empty(s.frames) ->
        {frame, s} = take(s)
        GenServer.reply(s.waiting, {:ok, frame})
        cancel(s.timer)
        deliver(%{s | waiting: nil, timer: nil})

      s.waiting != nil and s.ended != nil ->
        GenServer.reply(s.waiting, if(s.ended == :closed, do: {:error, :closed}, else: s.ended))
        cancel(s.timer)
        {:noreply, %{s | waiting: nil, timer: nil}}

      s.active == :once and not :queue.is_empty(s.frames) ->
        {frame, s} = take(s)
        Kernel.send(s.owner, {:tether_memory, self(), frame})
        deliver(%{s | active: false})

      s.active == :once and s.ended != nil ->
        Kernel.send(s.owner, ended(s.ended))
        {:stop, :normal, s}

      true ->
        {:noreply, s}
    end
  end

  defp too_big?(s) do
    case :queue.peek(s.frames) do
      {:value, frame} -> byte_size(frame) > s.size
      :empty -> false
    end
  end

  # The next frame, and room made for a waiting sender.
  defp take(s) do
    {{:value, frame}, frames} = :queue.out(s.frames)
    {frame, release(%{s | frames: frames, bytes: s.bytes - byte_size(frame)})}
  end

  defp release(s) do
    with true <- s.bytes <= @buffer,
         {{:value, from}, writers} <- :queue.out(s.writers) do
      GenServer.reply(from, :ok)
      release(%{s | writers: writers})
    else
      _ -> s
    end
  end

  defp ended(:closed), do: {:tether_memory_closed, self()}
  defp ended({:error, reason}), do: {:tether_memory_error, self(), reason}

  defp cancel(nil), do: :ok
  defp cancel(timer), do: Process.cancel_timer(timer)
end
