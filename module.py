class Module:
    def __init__(self, module_id, input_list=None, output_list=None, time=1, is_buffer=False, module_type=None):
        """
        module_id: 模块编号或名称（建议用字符串或整数）
        input_list: 输入信号编号列表
        output_list: 输出信号编号列表
        time: 模块数据处理时延（clk）
        """
        self.module_id = module_id
        self.input_list = list(input_list) if input_list else []
        self.output_list = list(output_list) if output_list else []
        self.time = time
        self.is_buffer = is_buffer
        # 如果未指定类型，默认类型就是 ID（即每个模块都是独一无二的类型）
        self.type = module_type if module_type else module_id

    def __repr__(self):
        return (f"Module(id={self.module_id}, "
                f"type={self.type}, " # 打印 type 方便调试
                f"inputs={self.input_list}, "
                f"outputs={self.output_list}, "
                f"time={self.time}, "
                f"is_buffer={self.is_buffer})\n")