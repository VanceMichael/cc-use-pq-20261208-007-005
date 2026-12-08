import { CYCLE, DISTRICT } from '../src/fixtures';
import { LIMITS } from '../src/model';
import { crc32, Writer } from '../src/wire/cursor';

/**
 * 构造“小型压缩包、巨型展开体积”的合成归档：
 * 存储字节远小于 4 MiB 接收预算，但每个帧声明 128 KiB 展开体积，
 * 第 65 帧使累计声明超过 8 MiB 的归档展开预算，应被整包退回。
 * 数据为合成输入，仅用于本地接收台测试，不能用于实际通航决定。
 */
export function expansionBomb(frameCount = 65, kindIndex = 0): Buffer {
  const payload = Buffer.alloc(40, 0);
  const writer = new Writer();
  writer.add(Buffer.from('ICED'));
  writer.u8(1);
  writer.u8(0);
  writer.u32(CYCLE);
  writer.text(DISTRICT);
  writer.u16(frameCount);
  for (let frame = 0; frame < frameCount; frame += 1) {
    writer.u8(kindIndex);
    writer.u8(0);
    writer.u32(frame + 1);
    writer.u32(payload.length);
    writer.u32(LIMITS.expandedFrameBytes);
    writer.u32(crc32(payload));
    writer.add(payload);
  }
  return writer.finish();
}
