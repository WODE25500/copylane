# CopyLane

[English](README.md) | 简体中文

**复制可以中断并恢复，完整性可以验证。**

CopyLane 是面向大文件、外置硬盘和媒体素材库的本地文件复制引擎。第一里程碑提供 Rust 核心库和 CLI：

- 递归复制目录，不跟随符号链接。
- Ctrl+C 或进程中断后，从已写入的临时文件继续。
- 可选的 BLAKE3 源与目标完整性校验。
- `fail`、`skip`、`overwrite`、`rename` 四种目标冲突策略。
- 覆盖目标前创建同卷备份，替换失败时恢复。
- 保留文件修改时间，并持久化任务清单。
- 为未来桌面 UI 提供进度事件。

当前是 `0.1.1` 预览版。桌面 UI、Explorer 集成、并行调度和任务队列将在后续里程碑实现。

## 构建

需要 Rust 1.89 或更新版本。

```powershell
cargo build --release -p copylane-cli
```

Windows 程序可从 [GitHub Releases](https://github.com/WODE25500/copylane/releases) 下载。当前二进制尚未进行代码签名，SmartScreen 可能提示。

## 使用

```powershell
copylane copy "E:\Media\Show" "F:\Backup" --to "D:\Archive"
copylane copy "D:\Archive\Show" --to "E:\Backup" --verify
copylane copy "source.mov" --to "D:\Archive" --conflict rename
```

冲突策略：

| 策略 | 行为 |
| --- | --- |
| `fail` | 规划阶段停止，保持现有文件不变 |
| `skip` | 保留目标中的现有项目 |
| `overwrite` | 先备份现有目标，替换成功后删除备份 |
| `rename` | 自动生成 `name (1).ext`、`name (2).ext` |

如果进程被 Ctrl+C 中断，重新执行相同命令即可恢复。连续按两次 Ctrl+C 会立即终止，并保留任务清单和临时文件。

## 安全模型

- 永不修改或删除源文件。
- 临时文件保存在目标根目录的 `.copylane/jobs/<job-id>` 下。
- 只有临时文件完整写入并完成所需校验后，才会替换最终目标。
- 覆盖目标前先移动到同卷备份；替换失败时恢复旧文件。
- 符号链接和其他非普通文件系统项会被拒绝。

## 已知限制

- 当前为顺序复制，不进行并行调度。
- 暂不恢复目录修改时间，只保留文件修改时间。
- 当前没有云端、网络、遥测或 Agent 集成。
- 任务清单是本地 JSON；损坏或未知格式会按失败关闭。

安全策略见 [SECURITY.md](SECURITY.md)，版本记录见 [CHANGELOG.md](CHANGELOG.md)。
