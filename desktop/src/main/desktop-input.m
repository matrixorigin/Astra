#import <Cocoa/Cocoa.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

static NSData *readStandardInput(void) {
  NSMutableData *data = [NSMutableData data];
  unsigned char buffer[16 * 1024];
  ssize_t count;
  while ((count = read(STDIN_FILENO, buffer, sizeof(buffer))) > 0) [data appendBytes:buffer length:(NSUInteger)count];
  return count < 0 ? nil : data;
}

static int writeStandardOutput(NSData *data) {
  size_t offset = 0;
  while (offset < data.length) {
    ssize_t written = write(STDOUT_FILENO, (const char *)data.bytes + offset, data.length - offset);
    if (written <= 0) return 1;
    offset += (size_t)written;
  }
  return 0;
}

int main(int argc, char **argv) {
  @autoreleasepool {
    if (argc != 2) return 2;
    NSString *mode = [NSString stringWithUTF8String:argv[1]];
    NSPasteboard *board = NSPasteboard.generalPasteboard;
    if ([mode isEqualToString:@"set"]) {
      NSData *bytes = readStandardInput();
      NSString *text = [[NSString alloc] initWithData:bytes encoding:NSUTF8StringEncoding];
      if (!text || text.length == 0) return 2;
      [board clearContents];
      if (![board setString:text forType:NSPasteboardTypeString]) return 1;
      NSString *count = [NSString stringWithFormat:@"%llu", (unsigned long long)board.changeCount];
      return writeStandardOutput([count dataUsingEncoding:NSUTF8StringEncoding]);
    }
    if ([mode isEqualToString:@"snapshot"]) {
      NSMutableArray *snapshot = [NSMutableArray array];
      for (NSPasteboardItem *item in board.pasteboardItems) {
        NSMutableDictionary *entry = [NSMutableDictionary dictionary];
        for (NSString *type in item.types) {
          NSData *data = [item dataForType:type];
          if (data) entry[type] = data;
        }
        [snapshot addObject:entry];
      }
      NSError *error = nil;
      NSData *data = [NSPropertyListSerialization dataWithPropertyList:snapshot
        format:NSPropertyListBinaryFormat_v1_0 options:0 error:&error];
      if (!data) {
        fprintf(stderr, "%s\n", error.localizedDescription.UTF8String);
        return 1;
      }
      return writeStandardOutput(data);
    }
    if ([mode isEqualToString:@"restore"]) {
      NSData *input = readStandardInput();
      if (!input || input.length <= sizeof(uint64_t)) return 1;
      uint64_t expectedCount = 0;
      memcpy(&expectedCount, input.bytes, sizeof(expectedCount));
      if ((uint64_t)board.changeCount != expectedCount) return 0;
      NSData *data = [input subdataWithRange:NSMakeRange(sizeof(uint64_t), input.length - sizeof(uint64_t))];
      NSError *error = nil;
      NSArray *snapshot = [NSPropertyListSerialization propertyListWithData:data
        options:NSPropertyListImmutable format:NULL error:&error];
      if (!snapshot) {
        fprintf(stderr, "%s\n", error.localizedDescription.UTF8String);
        return 1;
      }
      NSMutableArray *items = [NSMutableArray array];
      for (NSDictionary *entry in snapshot) {
        NSPasteboardItem *item = [[NSPasteboardItem alloc] init];
        for (NSString *type in entry) [item setData:entry[type] forType:type];
        [items addObject:item];
      }
      [board clearContents];
      return [board writeObjects:items] ? 0 : 1;
    }
    return 2;
  }
}
