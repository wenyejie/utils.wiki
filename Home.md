```typescript

// 选项
export interface IPublishSubscribeOptions {
  cache: boolean;
}

// 监听类型
export enum PublishSubscribeType {
  ON = 'on',
  ONCE = 'once'
}

// 实例化默认选项
const PublishSubscribeDefaultOptions: IPublishSubscribeOptions = {
  cache: false, // 缓存
};

// 监听默认选项
export interface IPublishSubscribeOnDefaultOptions {
  type: PublishSubscribeType,
  immediate: boolean
}

// 回调
export type PublishSubscribeCallback = (...args: any[]) => any

// 回调队列子项
export interface PublishSubscribeQueuesItem {
  type: PublishSubscribeType,
  callback: PublishSubscribeCallback
}

// 消息MAP子项
export interface IPublishSubscribeMessageItem {
  queues: PublishSubscribeQueuesItem[],
  result?: any
}


// 监听选项
const PublishSubscribeOnDefaultOptions: IPublishSubscribeOnDefaultOptions = {
  type: PublishSubscribeType.ON, // 类型
  immediate: false, // 是否立即执行
};

class PublishSubscribe {
  #messages: Map<string, IPublishSubscribeMessageItem> = new Map();
  #options: Partial<IPublishSubscribeOptions> = {};

  constructor(options?: Partial<IPublishSubscribeOptions>) {
    this.#options = Object.assign({ ...PublishSubscribeDefaultOptions }, options);
  }

  /**
   * 监听事件
   * @param name 事件名称
   * @param callback 事件回调
   * @param options 事件选项
   */
  on(name: string, callback: PublishSubscribeCallback, options?: Partial<IPublishSubscribeOnDefaultOptions>) {
    const {
      type,
      immediate
    } = Object.assign({ ...PublishSubscribeOnDefaultOptions }, options);
    if (!this.#messages.has(name)) {
      this.#messages.set(name, { queues: [] });
    }
    const message = <IPublishSubscribeMessageItem>this.#messages.get(name);

    const { result, queues } = message;

    if (queues.find(item => item.callback === callback)) {
      console.log(`The callback: ${ callback } already exists under name: ${ name }`);
      return;
    }

    queues.push({
      type,
      callback
    });

    if (immediate && Object.hasOwn(message, 'result')) {
      callback(...result);
    }
  }

  /**
   * 解除订阅
   * @param name
   * @param callback
   */
  off(name: string, callback: PublishSubscribeCallback | null) {
    if (!this.#messages.has(name)) {
      return;
    }
    // 释放所有
    if (callback === null) {
      this.#messages.delete(name);
      return;
    }
    const message = <IPublishSubscribeMessageItem>this.#messages.get(name);

    message.result = message.queues.filter(item => item.callback !== callback);
  }

  // 移除所有监听
  offAll () {
    this.#messages.clear();
  }

  /**
   * 监听
   * @param name
   * @param callback
   * @param immediate
   */
  once(name: string, callback:PublishSubscribeCallback, immediate: IPublishSubscribeOnDefaultOptions['immediate'] = false) {
    this.on(name, callback, { type: PublishSubscribeType.ONCE, immediate });
  }

  /**
   * 触发事件
   * @param name
   * @param args
   */
  emit(name: string, ...args: any[]) {

    const message = this.#messages.get(name) ?? { result: null, queues: [] };
    const { queues } = message;
    if (queues.length <= 0) {
      console.warn('No callback for this event `name`:', name);
      return;
    }

    if (this.#options.cache) {
      message.result = args;
    }

    queues.forEach(({ callback }) => callback(...args));
    message.queues = queues.filter(({ type }) => type !== 'once');
    this.#messages.set(name, message);
  }

  trigger = this.emit;

}

export default PublishSubscribe;
```