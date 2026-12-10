# datasource-contract — 2026-12-10 回滚锚点

- `*.before`：本次**修改过的已跟踪文件**在改动前（HEAD 67b0d6b）的版本。回滚 = `cp <文件>.before <原路径>`。
  （`finhack/collector/baseCollector.py.before` 是空文件——它原本就是空的占位。）
- `NEW_FILES.txt`：本次**新建**的文件清单。回滚 = 删除这些文件/目录。
- 快照不入生产数据、不含凭据。
