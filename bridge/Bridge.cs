using System;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using MTShared;
using MTShared.Network;
using MTShared.Types;

namespace MtBridge;

/// <summary>
/// In-process bridge for a Rust (or any native) host: loads .NET 8 via hostfxr,
/// calls TradeStream, which drives the vendor UDPClient.SendTradeSubscribe and
/// forwards every tick to a native callback.
/// </summary>
public static class Bridge
{
    private static volatile bool _stopRequested;

    [UnmanagedCallersOnly]
    public static void Stop()
    {
        _stopRequested = true;
    }

    private static string KeySeed(string clientToken, string exchangeName)
    {
        string b64 = Convert.ToBase64String(Encoding.UTF8.GetBytes(clientToken));
        byte[] hash;
        using (SHA512 sha = SHA512.Create())
        {
            hash = sha.ComputeHash(Convert.FromBase64String(b64));
        }
        return exchangeName + "|" + BitConverter.ToString(hash);
    }

    private static unsafe void SetErr(IntPtr errBuf, int errLen, string message)
    {
        if (errBuf == IntPtr.Zero || errLen <= 0)
        {
            return;
        }

        byte[] bytes = Encoding.UTF8.GetBytes(message);
        int n = Math.Min(bytes.Length, errLen - 1);
        byte* dst = (byte*)errBuf;
        for (int i = 0; i < n; i++)
        {
            dst[i] = bytes[i];
        }
        dst[n] = 0;
    }

    /// <summary>
    /// Blocking trade stream. Returns 0 on graceful stop, negative on error
    /// (error text is written to errBuf as UTF-8).
    /// </summary>
    [UnmanagedCallersOnly]
    public static unsafe int TradeStream(
        IntPtr addressUtf8,
        int port,
        IntPtr tokenUtf8,
        IntPtr exchangeUtf8,
        IntPtr marketUtf8,
        IntPtr symbolUtf8,
        IntPtr callback,
        IntPtr userData,
        IntPtr errBuf,
        int errLen)
    {
        try
        {
            _stopRequested = false;

            string address = Marshal.PtrToStringUTF8(addressUtf8) ?? string.Empty;
            string token = Marshal.PtrToStringUTF8(tokenUtf8) ?? string.Empty;
            string exchangeName = Marshal.PtrToStringUTF8(exchangeUtf8) ?? "BINANCE";
            string marketName = Marshal.PtrToStringUTF8(marketUtf8) ?? "FUTURES";
            string symbol = Marshal.PtrToStringUTF8(symbolUtf8) ?? string.Empty;

            if (callback == IntPtr.Zero)
            {
                SetErr(errBuf, errLen, "callback is null");
                return -2;
            }
            if (address.Length == 0)
            {
                SetErr(errBuf, errLen, "address is empty");
                return -2;
            }
            if (symbol.Length == 0)
            {
                SetErr(errBuf, errLen, "symbol is empty");
                return -2;
            }
            if (!Enum.TryParse<ExchangeType>(exchangeName, true, out ExchangeType exchangeType) ||
                exchangeType == ExchangeType.UNKNOWN)
            {
                SetErr(errBuf, errLen, "unknown exchange: " + exchangeName);
                return -2;
            }
            if (!Enum.TryParse<MarketType>(marketName, true, out MarketType marketType) ||
                marketType == MarketType.UNKNOWN)
            {
                SetErr(errBuf, errLen, "unknown market: " + marketName);
                return -2;
            }

            string seed = KeySeed(token, exchangeType.ToString());
            var cb = (delegate* unmanaged[Cdecl]<IntPtr, long, double, double, int, void>)callback;

            UDPClient client;
            try
            {
                client = new UDPClient(address, port, seed);
            }
            catch (Exception ex)
            {
                SetErr(errBuf, errLen, "UDPClient ctor failed: " + ex.Message);
                return -3;
            }

            var sw = Stopwatch.StartNew();
            while (!client.IsConnected && sw.ElapsedMilliseconds < 15000 && !_stopRequested)
            {
                try { client.ProcessEventData(); } catch { /* pump must not die */ }
                Thread.Sleep(5);
            }

            if (!client.IsConnected)
            {
                SetErr(errBuf, errLen, "not connected within 15s");
                try { client.Stop(); } catch { }
                return -4;
            }

            int subId = client.SendTradeSubscribe(
                exchangeType,
                marketType,
                symbol,
                (TradeListData data) =>
                {
                    if (data == null || data.trades == null)
                    {
                        return;
                    }
                    foreach (TradeUpdateData t in data.trades)
                    {
                        cb(userData,
                           Convert.ToInt64(t.tradeTime),
                           Convert.ToDouble(t.price),
                           Convert.ToDouble(t.quantity),
                           Convert.ToInt32(t.isBuyerMaker));
                    }
                },
                0);

            while (!_stopRequested)
            {
                try { client.ProcessEventData(); } catch { /* pump must not die */ }
                Thread.Sleep(2);
            }

            try
            {
                int id = subId;
                if (id >= 0)
                {
                    client.SendTradeUnsubscribe(ref id, exchangeType, marketType, symbol);
                }
            }
            catch { /* best effort */ }
            try { client.Stop(); } catch { /* best effort */ }

            return 0;
        }
        catch (Exception ex)
        {
            SetErr(errBuf, errLen, ex.ToString());
            return -1;
        }
    }
}
