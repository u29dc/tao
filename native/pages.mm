// Local, bounded batch adapter. Only framed data crosses the process boundary.
// No shell, temporary page files, embedded actions or external link traversal.
#import <Foundation/Foundation.h>
#import <CoreGraphics/CoreGraphics.h>
#import <Vision/Vision.h>
#import <ImageIO/ImageIO.h>
#include <poppler-document.h>
#include <poppler-page.h>
#include <algorithm>
#include <memory>
#include <bitset>
#include <numeric>
#include <vector>
#include <atomic>
#include <CommonCrypto/CommonDigest.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include "vision_pool.hpp"
namespace {
constexpr size_t maxFile = 256u << 20, maxText = 4u << 20, maxBatch = 6144;
constexpr CGFloat longEdge = 1900;
dispatch_semaphore_t recognition;
bool rapid = false;
NSMutableDictionary<NSData *, NSString *> *recognized;
NSMutableDictionary<NSData *, dispatch_group_t> *pending;
size_t cacheBytes = 0;

// Keep a bound on simultaneous Vision requests independently of PDF rendering.
unsigned visionSlots() {
    const char *value = getenv("TAO_VISION_SLOTS");
    if (!value || !*value) return rapid ? 10 : 8;
    char *end = nullptr;
    long slots = strtol(value, &end, 10);
    return !*end && slots > 0 && slots <= 12 ? (unsigned)slots : 0;
}
// Fail with the reserved split status before a batch can monopolise Vision.
std::atomic<unsigned> pageBudget{0};

NSData *readFile(NSString *path) {
    if (![path isKindOfClass:NSString.class] || ![path isAbsolutePath] ||
        [path rangeOfString:@"\0"].location != NSNotFound) return nil;
    int fd = open(path.fileSystemRepresentation, O_RDONLY | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW_ANY);
    if (fd < 0) return nil;
    struct stat st;
    bool ok = fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_size > 0 && static_cast<size_t>(st.st_size) <= maxFile;
    NSMutableData *bytes = ok ? [NSMutableData dataWithLength:st.st_size] : nil;
    size_t off = 0;
    while (off < bytes.length) {
        auto got = read(fd, static_cast<char *>(bytes.mutableBytes) + off, bytes.length - off);
        if (got < 0 && errno == EINTR) continue;
        if (got <= 0) { bytes = nil; break; }
        off += got;
    }
    close(fd);
    return bytes;
}

NSString *recognize(CGImageRef image) {
    if (!image) return nil;
    VNRecognizeTextRequest *req = [VNRecognizeTextRequest new];
    req.recognitionLevel = rapid ? VNRequestTextRecognitionLevelFast : VNRequestTextRecognitionLevelAccurate;
    req.usesLanguageCorrection = NO;
    req.recognitionLanguages = @[@"en-US"];
    VNImageRequestHandler *handler = [[VNImageRequestHandler alloc] initWithCGImage:image options:@{}];
    if (![handler performRequests:@[req] error:nil]) return nil;
    NSMutableArray *lines = [NSMutableArray array];
    for (VNRecognizedTextObservation *obs in req.results) {
        NSString *line = [obs topCandidates:1].firstObject.string;
        if (line.length) [lines addObject:line];
    }
    return [lines componentsJoinedByString:@"\n"];
}

NSString *scan(CGPDFPageRef page) {
    CGRect box = CGPDFPageGetBoxRect(page, kCGPDFCropBox);
    if (CGRectIsEmpty(box) || !isfinite(box.size.width) || !isfinite(box.size.height)) return nil;
    double scale = (rapid ? 1400 : longEdge) / std::max(box.size.width, box.size.height);
    if (!isfinite(scale) || scale <= 0) return nil;
    size_t w = std::max(1., round(box.size.width * scale)), h = std::max(1., round(box.size.height * scale));
    if (CGPDFPageGetRotationAngle(page) % 180) std::swap(w,h);
    CGColorSpaceRef gray = CGColorSpaceCreateDeviceGray();
    if (!gray) return nil;
    CGContextRef ctx = CGBitmapContextCreate(nullptr,w,h,8,w,gray,kCGImageAlphaNone);
    CGColorSpaceRelease(gray);
    if (!ctx) return nil;
    CGRect bounds = CGRectMake(0,0,w,h);
    CGContextSetGrayFillColor(ctx,1,1);
    CGContextFillRect(ctx,bounds);
    CGContextConcatCTM(ctx,CGPDFPageGetDrawingTransform(page,kCGPDFCropBox,bounds,0,true));
    CGContextDrawPDFPage(ctx,page);
    // Reuse only identical rendered pixels within this process. Padding is
    // excluded from the input by supplying the exact row stride above.
    struct Key {
        uint32_t width, height;
        unsigned char digest[CC_SHA256_DIGEST_LENGTH];
    } key = {(uint32_t)w, (uint32_t)h, {}};
    CC_SHA256(CGBitmapContextGetData(ctx), (CC_LONG)(w*h), key.digest);
    NSData *idKey = [NSData dataWithBytes:&key length:sizeof key];
    // Identical pages in different PDFs can arrive together. Only their
    // first owner spends a Vision slot. Wait outside the dictionary lock.
    dispatch_group_t ticket;
    for (;;) {
        @synchronized(recognized) {
            NSString *hit = recognized[idKey];
            if (hit) { CGContextRelease(ctx); return hit; }
            ticket = pending[idKey];
            if (!ticket) {
                ticket = dispatch_group_create();
                dispatch_group_enter(ticket);
                pending[idKey] = ticket;
                break;
            }
        }
        dispatch_group_wait(ticket, DISPATCH_TIME_FOREVER);
    }
    NSString *out = nil;
    CGImageRef img = rapid ? CGBitmapContextCreateImage(ctx) : nullptr;
    dispatch_semaphore_wait(recognition, DISPATCH_TIME_FOREVER);
    @try {
        out = rapid ? recognize(img) : lanes::run(ctx);
    } @finally {
        dispatch_semaphore_signal(recognition);
        if (img) CGImageRelease(img);
        CGContextRelease(ctx);
        @synchronized(recognized) {
            if (out && cacheBytes + out.length < (8u << 20) && recognized.count < 8192) {
                recognized[idKey] = out;
                cacheBytes += out.length;
            }
            [pending removeObjectForKey:idKey];
        }
        dispatch_group_leave(ticket);
    }
    return out;
}

NSString *annotation(CGPDFDictionaryRef d) {
    const char *t = nullptr;
    CGPDFDictionaryRef a;
    if (!CGPDFDictionaryGetName(d,"Subtype",&t) || strcmp(t,"Link") ||
        !CGPDFDictionaryGetDictionary(d,"A",&a) || !CGPDFDictionaryGetName(a,"S",&t)) return nil;
    CGPDFStringRef s = nullptr;
    if (!strcmp(t,"URI")) CGPDFDictionaryGetString(a,"URI",&s);
    if (!strcmp(t,"GoToR") && !CGPDFDictionaryGetString(a,"F",&s)) {
        CGPDFDictionaryRef spec;
        if (CGPDFDictionaryGetDictionary(a,"F",&spec) && !CGPDFDictionaryGetString(spec,"UF",&s))
            CGPDFDictionaryGetString(spec,"F",&s);
    }
    if (!s || CGPDFStringGetLength(s) > 8192) return nil;
    return CFBridgingRelease(CGPDFStringCopyTextString(s));
}

void links(CGPDFPageRef page, NSMutableOrderedSet *result, bool &partial) {
    CGPDFArrayRef ann;
    if (!CGPDFDictionaryGetArray(CGPDFPageGetDictionary(page),"Annots",&ann)) return;
    size_t n = CGPDFArrayGetCount(ann);
    for (size_t i=0; i<n; i++) {
        if (i >= 4096 || result.count >= 1024) { partial = true; return; }
        CGPDFDictionaryRef d;
        if (!CGPDFArrayGetDictionary(ann,i,&d)) continue;
        NSString *s = annotation(d);
        if (s.length) [result addObject:s];
    }
}

NSDictionary *record(NSString *text, NSArray *urls, NSArray *ocr, bool partial) {
    return @{@"ocr":ocr, @"text":text, @"links":urls, @"truncated":@(partial)};
}

NSDictionary *imageRecord(NSData *data) {
    auto src = CGImageSourceCreateWithData((__bridge CFDataRef)data,nullptr);
    if (!src) return nil;
    NSDictionary *opts = @{(id)kCGImageSourceCreateThumbnailFromImageAlways:@YES,
                           (id)kCGImageSourceCreateThumbnailWithTransform:@YES,
                           (id)kCGImageSourceThumbnailMaxPixelSize:@(longEdge)};
    CGImageRef img = CGImageSourceCreateThumbnailAtIndex(src,0,(__bridge CFDictionaryRef)opts);
    CFRelease(src);
    NSString *s = recognize(img);
    if (img) CGImageRelease(img);
    return s ? record(@"\f",@[],@[s],false) : nil;
}

// A scanned sheet sometimes has a searchable footer. Look for a large
// raster resource only on low-information pages. A page number alone
// should neither mask a scan nor force OCR of every sparse slide.
bool largeRaster(CGPDFPageRef page) {
    CGPDFDictionaryRef resources, objects;
    if (!CGPDFDictionaryGetDictionary(CGPDFPageGetDictionary(page),"Resources",&resources) ||
        !CGPDFDictionaryGetDictionary(resources,"XObject",&objects)) return false;
    __block bool found = false;
    CGPDFDictionaryApplyBlock(objects, ^bool(const char *,CGPDFObjectRef obj,void *) {
        CGPDFStreamRef stream;
        if (!CGPDFObjectGetValue(obj,kCGPDFObjectTypeStream,&stream)) return true;
        auto d = CGPDFStreamGetDictionary(stream);
        CGPDFInteger w, h;
        const char *kind = nullptr;
        if (CGPDFDictionaryGetName(d,"Subtype",&kind) && !strcmp(kind,"Image") &&
            CGPDFDictionaryGetInteger(d,"Width",&w) && CGPDFDictionaryGetInteger(d,"Height",&h) &&
            std::min(w,h) >= 600 && std::max(w,h) >= 900) found = true;
        return !found;
    },nullptr);
    return found;
}

bool suspectLayer(NSString *text, CGPDFPageRef page) {
    size_t readable = 0, broken = 0;
    for (NSUInteger i=0; i<text.length; ++i) {
        unichar c = [text characterAtIndex:i];
        if ([NSCharacterSet.alphanumericCharacterSet characterIsMember:c]) ++readable;
        else if (c == 0xfffd || (c >= 0xe000 && c <= 0xf8ff)) ++broken;
    }
    return (broken >= 5 && broken > readable) || (readable <= 8 && page && largeRaster(page));
}

NSDictionary *extract(NSData *data, int limit, int scanLimit) {
    std::unique_ptr<poppler::document> doc(poppler::document::load_from_raw_data(
        static_cast<const char *>(data.bytes), (int)data.length));
    if (!doc || doc->is_locked() || doc->pages() < 1) return nil;
    auto provider = CGDataProviderCreateWithCFData((__bridge CFDataRef)data);
    if (!provider) return nil;
    CGPDFDocumentRef raw = CGPDFDocumentCreateWithProvider(provider);
    CGDataProviderRelease(provider);
    std::unique_ptr<CGPDFDocument,decltype(&CGPDFDocumentRelease)> pdf(raw,CGPDFDocumentRelease);
    bool partial = doc->pages() > limit || !raw;
    auto urls = [NSMutableOrderedSet orderedSet];
    auto text = [NSMutableString string];
    std::bitset<512> needsScan;
    size_t bytes = 0;
    int n = std::min(limit, doc->pages()), done = 0;
    for (int i=0; i<n; ++i) @autoreleasepool {
        std::unique_ptr<poppler::page> p(doc->create_page(i));
        if (!p) { partial = true; break; }
        auto chars = p->text(poppler::rectf(), poppler::page::physical_layout).to_utf8();
        bytes += chars.size() + 1;
        if (bytes > maxText) { partial = true; break; }
        auto page = raw ? CGPDFDocumentGetPage(raw,i+1) : nullptr;
        if (!chars.empty()) {
            NSString *s = [[NSString alloc] initWithBytes:chars.data() length:chars.size() encoding:NSUTF8StringEncoding];
            if (!s) return nil;
            if (i < scanLimit) {
                NSString *layer = [s stringByTrimmingCharactersInSet:NSCharacterSet.whitespaceAndNewlineCharacterSet];
                if (!layer.length || ((layer.length <= 48 || [layer containsString:@"\uFFFD"]) &&
                                      suspectLayer(layer, page))) needsScan.set(i);
            }
            [text appendString:[s stringByReplacingOccurrencesOfString:@"\f" withString:@"\n"]];
        } else if (i < scanLimit) needsScan.set(i);
        [text appendString:@"\f"];
        ++done;
        if (page) links(page,urls,partial);
        else partial = true;
    }
    // Release Poppler font and page data before any queue waits.
    doc.reset();
    if (!done) return nil;
    auto ocr = [NSMutableArray array];
    if (raw && scanLimit && needsScan.any()) {
        if (pageBudget.fetch_add(needsScan.count()) + needsScan.count() > (rapid ? 8000u : 3500u)) _exit(3);
        size_t size = 0;
        // A busy Vision service may fail a request during model startup.
        // Retry the failed page once, never a successful blank result. Bound
        // the extra work if the service is unavailable for the whole file.
        unsigned retries = 2;
        for (int i=1; i<=std::min(done,scanLimit); ++i) @autoreleasepool {
            if (!needsScan.test(i-1)) continue;
            while (ocr.count < (NSUInteger)i-1) [ocr addObject:@""];
            auto page = CGPDFDocumentGetPage(raw,i);
            NSString *s = page ? scan(page) : nil;
            if (!s && page && retries) {
                --retries;
                s = scan(page);
            }
            size += [s lengthOfBytesUsingEncoding:NSUTF8StringEncoding];
            if (size > maxText) { partial = true; break; }
            if (!s) partial = true;
            [ocr addObject:s ?: @""];
        }
    }
    return record(text,urls.array,ocr,partial);
}
// Rust can begin the more expensive portable retry while Vision continues.
// This hint contains no text. The consumer checks the completed JSON row
// before accepting a retry, so a failed or split batch cannot publish results.
size_t retryHint(NSDictionary *row) {
    NSArray *pages = row[@"ocr"];
    if (!pages.count || [row[@"truncated"] boolValue]) return 0;
    auto whitespace = NSCharacterSet.whitespaceAndNewlineCharacterSet;
    if ([row[@"text"] stringByTrimmingCharactersInSet:whitespace].length) return 0;
    for (NSString *page in pages)
        if ([page stringByTrimmingCharactersInSet:whitespace].length) return 0;
    return pages.count;
}

void publishHint(size_t id, size_t count) {
    if (count && (printf("!%zu:%zu\n", id, count) < 0 || fflush(stdout))) _exit(4);
}

int pageCount(const char *s) {
    if (!*s || strspn(s, "0123456789") != strlen(s)) return -1;
    long n = strtol(s, nullptr, 10);
    return n >= 0 && n <= 512 ? static_cast<int>(n) : -1;
}
} // namespace

int main(int argc, char **argv) {
    @autoreleasepool {
        if (argc == 2 && !strcmp(argv[1], "vision")) {
            alarm(350);
            return lanes::worker(recognize);
        }
        if (argc != 4) return 2;
        rapid = !strcmp(argv[1],"quick");
        if (!rapid && strcmp(argv[1],"pdf") && strcmp(argv[1],"image")) return 2;
        bool image = !strcmp(argv[1],"image");
        int limit = pageCount(argv[2]), ocr = pageCount(argv[3]);
        const char *stream = getenv("TAO_STREAM_RETRY");
        bool hints = !image && stream && !strcmp(stream, "1");
        if (limit < 1 || limit > 512 || ocr < 0 || ocr > limit) return 2;
        // Give a large batch a chance to finish as smaller frames. A timed
        // out single input still fails and preserves the previous snapshot.
        if (signal(SIGALRM, [](int) { _exit(3); }) == SIG_ERR) return 2;
        alarm(350);
        auto input = [NSMutableData dataWithLength:8<<20];
        auto n = fread(input.mutableBytes,1,input.length,stdin);
        if (n >= input.length || !n) return 2;
        input.length = n;
        NSArray *paths = [NSJSONSerialization JSONObjectWithData:input options:0 error:nil];
        if (![paths isKindOfClass:NSArray.class] || paths.count > maxBatch || !paths.count) return 2;
        auto owners = [NSMutableDictionary<NSData *, NSNumber *> dictionary];
        auto rows = [NSMutableArray array];
        for (NSUInteger i=0; i<paths.count; ++i) [rows addObject:NSNull.null];
        recognized = [NSMutableDictionary dictionary];
        pending = [NSMutableDictionary dictionary];
        unsigned slots = visionSlots();
        if (!slots || (!rapid && slots > lanes::maxLanes)) return 2;
        recognition = dispatch_semaphore_create(slots);
        std::vector<size_t> order(paths.count), sizes(paths.count);
        std::iota(order.begin(),order.end(),0);
        for (size_t i=0; i<paths.count; ++i) {
            struct stat info;
            NSString *path = paths[i];
            if ([path isKindOfClass:NSString.class] && path.isAbsolutePath &&
                !lstat(path.fileSystemRepresentation,&info) && S_ISREG(info.st_mode) &&
                (size_t)info.st_size <= maxFile) sizes[i]=info.st_size;
        }
        std::stable_sort(order.begin(),order.end(),[&](size_t a,size_t b){ return sizes[a]>sizes[b]; });
        // If a duplicate arrives before its owner finishes, send both
        // hints together. Otherwise its shared pixels may be evicted by
        // the portable recognizer before the final JSON array arrives.
        std::vector<std::vector<size_t>> followers(paths.count);
        auto *waiting = followers.data();
        std::vector<size_t> retryCounts(paths.count);
        size_t *retries = retryCounts.data();
        const size_t *ids = order.data();
        __block size_t next = 0;
        const size_t lanes = std::min<size_t>(image ? 3 : 12,paths.count);
        __block size_t total = 0;
        dispatch_apply(lanes, dispatch_get_global_queue(QOS_CLASS_USER_INITIATED,0), ^(size_t) {
            for (;;) @autoreleasepool {
                size_t i;
                @synchronized(rows) {
                    if (next == paths.count) break;
                    i = ids[next++];
                }
                NSDictionary *row = nil;
                @try {
                    try {
                        NSData *bytes = readFile(paths[i]);
                        if (bytes && !image) {
                            // Reserve a slot per distinct input. Duplicates can
                            // skip immediately. Resolve them after all lanes join.
                            unsigned char digest[CC_SHA256_DIGEST_LENGTH];
                            CC_SHA256(bytes.bytes,(CC_LONG)bytes.length,digest);
                            NSData *key = [NSData dataWithBytes:digest length:sizeof digest];
                            @synchronized(rows) {
                                NSNumber *owner = owners[key];
                                if (owner) {
                                    rows[i] = owner;
                                    if (hints) {
                                        size_t id = owner.unsignedIntegerValue;
                                        if (rows[id] == NSNull.null) waiting[id].push_back(i);
                                        else publishHint(i, retries[id]);
                                    }
                                    continue;
                                }
                                owners[key] = @(i);
                            }
                        }
                        if (bytes) row = image ? imageRecord(bytes) : extract(bytes,limit,ocr);
                    } catch (...) { row = nil; }
                } @catch (NSException *) { row = nil; }
                if (hints) retries[i] = retryHint(row);
                NSData *out = [NSJSONSerialization dataWithJSONObject:row ?: record(@"",@[],@[],true) options:0 error:nil];
                @synchronized(rows) {
                    total += out.length;
                    if (total > (120u << 20) || !out) _exit(3);
                    rows[i] = out;
                    if (retries[i]) {
                        publishHint(i, retries[i]);
                        for (size_t alias : waiting[i]) publishHint(alias, retries[i]);
                    }
                }
            }
        });
        for (NSUInteger i=0; i<rows.count; i++) {
            if (![rows[i] isKindOfClass:NSNumber.class]) continue;
            NSUInteger owner = [rows[i] unsignedIntegerValue];
            NSData *payload = rows[owner];
            total += payload.length;
            if (total > (120u << 20)) return 3;
            rows[i] = payload;
        }
        putchar('[');
        for (NSUInteger i=0; i<rows.count; i++) {
            if (i) putchar(',');
            NSData *row = rows[i];
            if (fwrite(row.bytes,1,row.length,stdout) != row.length) return 4;
        }
        puts("]");
        return fflush(stdout) ? 4 : 0;
    }
}
