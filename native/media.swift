import Foundation
import PDFKit
import Vision
import ImageIO

let data = FileHandle.standardInput.readDataToEndOfFile()
var rows = [String]()
var budget = 24000
func append(_ location: String, _ text: String?) {
    let value = text?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
    if value.isEmpty {
        rows.append(location + "：未提取到文字，可能需要 OCR")
    } else if budget == 0 {
        rows.append(location + "：超出摘录预算，未读取")
    } else {
        let excerpt = String(value.prefix(budget))
        budget -= excerpt.count
        rows.append(location + "：" + excerpt + (excerpt == value ? "" : "（已截断）"))
    }
}
if data.starts(with: Data("%PDF-".utf8)) {
    guard let doc = PDFDocument(data: data), !doc.isLocked, doc.allowsCopying,
          (1...100).contains(doc.pageCount) else { exit(2) }
    for i in 0..<doc.pageCount {
        autoreleasepool {
            if budget > 0 { append("第\(i+1)页 文本层", doc.page(at: i)?.string) } else { rows.append("第\(i+1)页 超出摘录预算，未读取") }
        }
    }
} else {
    guard let source = CGImageSourceCreateWithData(data as CFData, nil),
          CGImageSourceGetCount(source) == 1,
          let props = CGImageSourceCopyPropertiesAtIndex(source, 0, nil) as? [CFString:Any],
          let w = props[kCGImagePropertyPixelWidth] as? Int,
          let h = props[kCGImagePropertyPixelHeight] as? Int,
          w > 0, h > 0, w <= 20000000/h else { exit(3) }
    let request = VNRecognizeTextRequest()
    request.recognitionLanguages = ["zh-Hans","en-US"]
    request.recognitionLevel = .accurate
    do {
        try VNImageRequestHandler(data: data, options: [:]).perform([request])
        let lines = (request.results ?? []).compactMap { $0.topCandidates(1).first?.string }
        append("本机 OCR，仅文字，未分析画面", lines.joined(separator: "\n"))
    } catch { exit(4) }
}
print(rows.joined(separator:"\n"))
