# 序列化与类型契约

`forest-serde` 提供语言无关的 Schema、Value 及结构化编解码，`forest-serde-macros` 提供 Rust 类型映射宏。公共导出位于 `prelude`。

本文只说明类型表达、转换和序列化，不定义模块 ABI、调度器、调用权限、数据库或框架生命周期。运行时设计方向另见[模块运行时架构](01-module-runtime.md)和[状态与访问详细设计](02-state-access-and-reload.md)。

## 类型与值

`Schema` 表达结构类型；`Value` 表达独立值树。Rust `TypeId` 只参与本地类型图构造，导出的 Schema 使用索引引用。Record、Variant 和命名载荷使用有序映射，使同一 Rust 类型重复生成的 Schema 具有稳定的字段遍历和引用编号。不同但结构等价的类型图不承诺编码字节相同。

结构名称使用不可变的 `Symbol`，其身份由字符串内容决定。Derive 宏通过 `Symbol::from_static` 借用静态字段名和标签，不为每次出现分配字符串；二进制解码让同一文档内的重复名称共享 `Arc<str>`。名称没有全局驻留池，离开文档后由持有它的值自行维持生命周期。`SymbolId` 是另一种类型，只表示文档内的传输编号，不作为逻辑名称。手写 Value 的字段名、标签可用 `.into()` 构造 Symbol，普通正文仍用 `Value::String(String)`。

Schema 语言独立于 Rust。例如：

```text
schema Request = { text: string };
schema Reply = variant { Ok(string), Err(string) };
export Request;
```

`parse_schema` 将该文本解析为类型图。对应输入 Value 可写成 `{ text: "hello" }`；模块间按这份结构契约通信，不需要共享 Rust 类型源码或库。插件可发布自己的 Schema 文本，Rust、C 等实现分别选择自己的内部表示。

`DeriveSchema` 和 `DeriveValue` 是 Rust 的可选映射工具，从本地类型生成对应 Schema 与 Value 转换，包括泛型和递归类型；它们不是跨模块类型身份，也不要求调用双方依赖同一个 crate。

`bytes` 表示变长不透明字节，对应 `Value::Bytes` 和 Rust `Vec<u8>`，二进制编码不会为每个字节建立一个 Value 节点。`bytes N` 仍表示长度固定为 N 的字节数组，且是 `bytes` 的子类型。媒体字节等载荷通过这一公开 Schema 传递，无需转为 base64 字符串。

`optional T` 是 `variant { None, Some(T) }` 的语法糖，Schema 和 Value 不含独立的 Optional 分支。Rust `Option<T>` 与同形普通枚举使用相同的类型检查、子类型和转换规则；`null`、`some value` 分别构造空载荷 `None` 与单元素载荷 `Some`。嵌套 Optional 保留每层枚举，不折叠 `Some(None)`。

```rust
use forest_serde::{DeriveSchema, DeriveValue};
use forest_serde::adt::{AsSchema, AsValue};

#[derive(DeriveSchema, DeriveValue)]
struct State<T> {
    revision: i64,
    data: T,
}

let state = State { revision: 1, data: "hello".to_owned() };
let value = state.as_value();
assert!(value.check(&State::<String>::as_schema(), false));
let restored = State::<String>::from_value(value)?;
```

## 转换规则

结构子类型与解码采用以下规则：

- `I32` 可以提升为 `i64`；不进行反向缩窄或其他猜测转换。
- Record 按目标字段读取，额外字段忽略；缺少字段是错误。`Option<T>` 字段缺失不等于该字段的值是 `None`。
- Tuple 和未命名 Variant 载荷读取目标所需前缀，长度不足是错误，额外尾部忽略。
- 空 Record 和空 Tuple 可以互操作；空结构的转换忽略源结构中的额外字段或元素。空 Variant 载荷同理。
- 固定数组使用 const generics 表达长度。
- Map 键转换产生冲突时返回错误，不静默覆盖记录。Map Schema 的键类型仍保持不变性。
- `Value::check(schema, true)` 是显式宽松校验，允许部分跨形状匹配；`AsValue::from_value` 不启用宽松模式，也不猜测输入形状。

投影是有损的：读取旧类型后重新保存，只保留目标类型中的字段，不提供未知字段透传。自定义 `AsValue` 与 `AsSchema` 实现必须自行遵守其声明的转换契约。

## 类型化错误

`AsValue::from_value` 返回 `Result<T, DecodeError>`。错误通过枚举携带类型、字段、索引、长度、未知 Variant 标签或 Map 键冲突等数据；`Display` 只用于展示，调用方不解析错误字符串。错误本身支持 Serde 编解码。

## 编码与当前限制

- Schema 的 Serde 编码统一为根类型在索引 0 的类型表，序列化与反序列化对称。拒绝空类型表和越界引用。
- Value 与 Schema 都支持 Serde。Map 编码为有序键值对序列，支持 JSON 中的任意结构键并拒绝重复编码键。文本 DSL 的字符串遵循 JSON 转义，格式化保留 Variant 的外层载荷结构，避免单个 Tuple/Record 字段被展开。
- 二进制 Value 与 Schema 各自包含一张文档级符号表，枚举标签、Record 字段名和命名载荷字段名以 `SymbolId(u32)` 引用。同一名称在整棵结构中只传一次；普通字符串及 bytes 不参与符号化。`None`、`Some` 使用全局常量声明的保留符号，不占文档表项。完整布局见[符号表二进制编码](37-binary-symbols.md)。
- 符号索引只参与传输，不参与逻辑值的相等、哈希或排序。不同文档可给同名符号分配不同索引，解码后仍可作为相同的 Map 键；符号表不跨调用共享，不绑定模块实例。
- Schema 以引用表示递归结构，结构兼容性由类型图判定。
- 原生目标保留 `stacksafe` 调用栈增长；Wasm 目标不依赖原生栈切换，递归受其执行栈限制。当前不承诺任意深度的输入可成功处理。
- 尚未扩展浮点数和无符号整数。
- 文本中的字符串由迭代扫描确定边界，再按 JSON 规则解码；较长的转义字符串不递归推进词法器，配置提示词可按同一无损文本格式编辑。
- 包声明使用 TOML，引用的 Schema 和默认 Value 使用 Forest 文本；JSON 用于可读 SQLite 数据，固定 bincode 编码用于[Wasm ABI](13-runtime-and-sdk.md)。ABI 没有版本协商，宿主、SDK 和插件应配套构建。单例身份由 Manifest 的对象 Token 确定。热重载保留已有配置键及其等价 Schema 和当前值，可更新默认值或追加带默认值的键。
