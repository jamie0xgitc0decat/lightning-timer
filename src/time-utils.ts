export class TimeUtils {
  static getNanoseconds(): bigint {
    const hrTime = process.hrtime.bigint();
    return hrTime;
  }

  static getCurrentTimeNano(): bigint {
    const now = Date.now();
    const nanoTime = BigInt(now) * 1000000n;
    const hrTime = process.hrtime.bigint();
    const hrNano = hrTime % 1000000n;
    return nanoTime + hrNano;
  }

  static nanoToMillis(nanos: bigint): number {
    return Number(nanos / 1000000n);
  }

  static millisToNano(millis: number): bigint {
    return BigInt(Math.floor(millis)) * 1000000n;
  }

  static addMillisToNano(nanos: bigint, millis: number): bigint {
    return nanos + this.millisToNano(millis);
  }

  static diffNano(a: bigint, b: bigint): bigint {
    return a > b ? a - b : b - a;
  }
}